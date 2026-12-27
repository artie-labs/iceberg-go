// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package s3

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/artie-labs/iceberg-go/awsconfig"
	internalaws "github.com/artie-labs/iceberg-go/internal/awsconfig"
	"github.com/artie-labs/iceberg-go/io"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/auth/bearer"
	smithymiddleware "github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"gocloud.dev/blob"
	"gocloud.dev/blob/s3blob"
)

// ParseAWSConfig parses S3 properties and returns a configuration.
func ParseAWSConfig(ctx context.Context, props map[string]string) (*aws.Config, error) {
	opts := []func(*config.LoadOptions) error{}

	if tok, ok := props["token"]; ok {
		opts = append(opts, config.WithBearerAuthTokenProvider(
			&bearer.StaticTokenProvider{Token: bearer.Token{Value: tok}},
		))
	}

	if region, ok := props[io.S3Region]; ok {
		opts = append(opts, config.WithRegion(region))
	} else if region, ok := props[io.S3ClientRegion]; ok {
		opts = append(opts, config.WithRegion(region))
	}

	accessKey, secretAccessKey := props[io.S3AccessKeyID], props[io.S3SecretAccessKey]
	token := props[io.S3SessionToken]
	if err := internalaws.ValidateStaticCredentials(io.S3AccessKeyID, io.S3SecretAccessKey, io.S3SessionToken, accessKey, secretAccessKey, token); err != nil {
		return nil, err
	}
	if remoteSigningEnabled(props) {
		opts = append(opts, config.WithCredentialsProvider(aws.AnonymousCredentials{}))
	} else if accessKey != "" {
		opts = append(opts, config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			accessKey, secretAccessKey, token,
		)))
	}

	key, proxyURL, ok, err := s3HTTPClientKeyFromProps(props)
	if err != nil {
		return nil, err
	}
	if ok {
		opts = append(opts, config.WithHTTPClient(sharedS3HTTPClient(key, proxyURL, nil).buildable))
	}

	credsKey := s3CredsKey(props)
	awscfg := new(aws.Config)
	*awscfg, err = config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, err
	}

	own, ok := awscfg.Credentials.(*aws.CredentialsCache)
	if ok && !remoteSigningEnabled(props) &&
		!aws.IsCredentialsProvider(own, credentials.StaticCredentialsProvider{}) {
		awscfg.Credentials = sharedCredentials{CredentialsCache: own, shared: sharedS3Credentials(credsKey, own)}
	}

	return awscfg, nil
}

// s3Creds holds one default-chain credentials cache per distinct setting, so
// repeated LoadFS calls reuse expiring credentials from STS, IMDS or the
// container endpoint instead of fetching them each time.
var (
	s3CredsMu sync.Mutex
	s3Creds   = map[[32]byte]*aws.CredentialsCache{}
)

// sharedCredentials serves credentials that can expire from the shared cache,
// which refreshes them. Credentials that never expire come from this call's
// own cache, so a new LoadFS picks up a rotated key as it did before sharing.
type sharedCredentials struct {
	*aws.CredentialsCache
	shared *aws.CredentialsCache
}

func (c sharedCredentials) Retrieve(ctx context.Context) (aws.Credentials, error) {
	creds, err := c.shared.Retrieve(ctx)
	if err != nil || creds.CanExpire {
		return creds, err
	}

	return c.CredentialsCache.Retrieve(ctx)
}

// s3CredsKey hashes everything the default credential chain depends on. It
// hashes rather than stores the values so no secret is kept as a map key.
func s3CredsKey(props map[string]string) [32]byte {
	h := sha256.New()
	for _, k := range []string{io.S3Region, io.S3ClientRegion, io.S3ProxyURI, io.S3ConnectTimeout} {
		v, ok := props[k]
		fmt.Fprintf(h, "%s=%t:%q\n", k, ok, v)
	}

	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "AWS_") {
			env = append(env, kv)
		}
	}
	slices.Sort(env)
	for _, kv := range env {
		fmt.Fprintf(h, "%q\n", kv)
	}

	cfgFile := cmp.Or(os.Getenv("AWS_CONFIG_FILE"), config.DefaultSharedConfigFilename())
	credsFile := cmp.Or(os.Getenv("AWS_SHARED_CREDENTIALS_FILE"), config.DefaultSharedCredentialsFilename())
	for _, f := range []string{cfgFile, credsFile} {
		var mtime, size int64
		if fi, err := os.Stat(f); err == nil {
			mtime, size = fi.ModTime().UnixNano(), fi.Size()
		}
		fmt.Fprintf(h, "%q:%d:%d\n", f, mtime, size)
	}

	return [32]byte(h.Sum(nil))
}

func sharedS3Credentials(key [32]byte, p *aws.CredentialsCache) *aws.CredentialsCache {
	s3CredsMu.Lock()
	defer s3CredsMu.Unlock()
	if shared, ok := s3Creds[key]; ok {
		return shared
	}
	if len(s3Creds) >= 64 {
		clear(s3Creds)
	}
	s3Creds[key] = p

	return p
}

type s3HTTPClientKey struct {
	hasProxy       bool
	proxy          string
	connectTimeout time.Duration
}

type s3HTTPClient struct {
	key       s3HTTPClientKey
	roots     *x509.CertPool
	buildable *awshttp.BuildableClient
	frozen    aws.HTTPClient
}

// s3HTTPClients holds one client per distinct proxy, connect timeout and CA
// bundle, so FileIOs with the same settings share keep-alive connections
// instead of each holding its own until s3IdleConnTimeout. It is a slice
// because a CertPool is not comparable.
var (
	s3HTTPClientsMu sync.Mutex
	s3HTTPClients   []*s3HTTPClient
)

// s3HTTPClientKeyFromProps parses the s3.proxy-uri and s3.connect-timeout
// properties. ok is false if neither is set.
func s3HTTPClientKeyFromProps(props map[string]string) (key s3HTTPClientKey, proxyURL *url.URL, ok bool, err error) {
	proxy, hasProxy := props[io.S3ProxyURI]
	timeout, hasTimeout := props[io.S3ConnectTimeout]
	if hasProxy {
		if proxyURL, err = url.Parse(proxy); err != nil {
			return key, nil, false, fmt.Errorf("invalid s3 proxy url %q: %w", proxy, err)
		}
		key.hasProxy = true
		key.proxy = proxyURL.String()
	}
	if hasTimeout {
		if key.connectTimeout, err = parseS3ConnectTimeout(timeout); err != nil {
			return key, nil, false, err
		}
	}

	return key, proxyURL, hasProxy || hasTimeout, nil
}

// sharedS3HTTPClient returns the shared client for the given settings. roots
// replaces the system root CAs if it is not nil.
func sharedS3HTTPClient(key s3HTTPClientKey, proxyURL *url.URL, roots *x509.CertPool) *s3HTTPClient {
	s3HTTPClientsMu.Lock()
	defer s3HTTPClientsMu.Unlock()
	for _, c := range s3HTTPClients {
		if c.key == key && c.roots.Equal(roots) {
			return c
		}
	}

	b := newS3BuildableClient()
	if proxyURL != nil {
		b = b.WithTransportOptions(func(t *http.Transport) {
			t.Proxy = http.ProxyURL(proxyURL)
		})
	}
	if key.connectTimeout > 0 {
		b = b.WithDialerOptions(func(d *net.Dialer) {
			d.Timeout = key.connectTimeout
		})
	}
	if roots != nil {
		b = b.WithTransportOptions(func(t *http.Transport) {
			if t.TLSClientConfig == nil {
				t.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
			}
			t.TLSClientConfig.RootCAs = roots
		})
	}

	c := &s3HTTPClient{key: key, roots: roots, buildable: b, frozen: b.Freeze()}
	s3HTTPClients = append(s3HTTPClients, c)

	return c
}

func findSharedS3HTTPClient(b *awshttp.BuildableClient) *s3HTTPClient {
	s3HTTPClientsMu.Lock()
	defer s3HTTPClientsMu.Unlock()
	for _, c := range s3HTTPClients {
		if c.buildable == b {
			return c
		}
	}

	return nil
}

func parseS3ConnectTimeout(timeout string) (time.Duration, error) {
	var duration time.Duration
	if seconds, err := strconv.ParseFloat(timeout, 64); err == nil {
		duration = time.Duration(seconds * float64(time.Second))
	} else {
		parsedDuration, err := time.ParseDuration(timeout)
		if err != nil {
			return 0, fmt.Errorf("invalid s3.connect-timeout %q: must be seconds as a number or a Go duration string", timeout)
		}
		duration = parsedDuration
	}

	if duration <= 0 {
		return 0, errors.New("s3.connect-timeout must be a positive duration")
	}

	return duration, nil
}

// S3 transport tuning shared by all S3 BuildableClient paths.
const (
	s3MaxIdleConns        = 256
	s3MaxIdleConnsPerHost = 256
	s3MaxConnsPerHost     = 2048
	s3IdleConnTimeout     = 90 * time.Second
)

// newS3BuildableClient returns an AWS buildable HTTP client with the S3
// transport tuning applied. Subsequent WithTransportOptions/WithDialerOptions
// calls preserve this tuning, since the builder clones the transport forward.
func newS3BuildableClient() *awshttp.BuildableClient {
	return awshttp.NewBuildableClient().WithTransportOptions(applyS3TransportTuning)
}

// defaultS3HTTPClient is used when no HTTP client is configured. It is shared
// so keep-alive connections are reused across FileIOs instead of each one
// holding its own idle connections until s3IdleConnTimeout. It is frozen
// because the SDK clones a BuildableClient's transport for non-legacy
// defaults modes.
var defaultS3HTTPClient = newS3BuildableClient().Freeze()

func applyS3TransportTuning(t *http.Transport) {
	t.MaxIdleConns = s3MaxIdleConns
	t.MaxIdleConnsPerHost = s3MaxIdleConnsPerHost
	t.MaxConnsPerHost = s3MaxConnsPerHost
	t.IdleConnTimeout = s3IdleConnTimeout
}

// resolveUsePathStyle determines whether the S3 client should use
// path-style addressing. It defaults to virtual-hosted style for
// standard AWS S3 and path-style for custom endpoints (e.g. MinIO).
// The s3.force-virtual-addressing property can override either default.
func resolveUsePathStyle(endpoint string, props map[string]string) bool {
	usePathStyle := endpoint != ""
	if forceVirtual, ok := props[io.S3ForceVirtualAddressing]; ok {
		if cfgForceVirtual, err := strconv.ParseBool(forceVirtual); err == nil {
			usePathStyle = !cfgForceVirtual
		}
	}

	return usePathStyle
}

// resolveS3AWSConfig returns the AWS config for the S3 FileIO, preferring an
// ambient context config but letting explicit s3.* credentials override it.
func resolveS3AWSConfig(ctx context.Context, props map[string]string) (*aws.Config, error) {
	if err := internalaws.ValidateStaticCredentials(
		io.S3AccessKeyID, io.S3SecretAccessKey, io.S3SessionToken,
		props[io.S3AccessKeyID], props[io.S3SecretAccessKey], props[io.S3SessionToken],
	); err != nil {
		return nil, err
	}

	var (
		base *aws.Config
		err  error
	)
	if v := awsconfig.FromContext(ctx); v != nil {
		base = v
	} else if base, err = ParseAWSConfig(ctx, props); err != nil {
		return nil, err
	}

	// Always copy so overrides (and the caller's later HTTPClient assignment)
	// never touch a shared context config.
	cfg := *base

	// Explicit region overrides the context config; an unset region falls through.
	if r := props[io.S3Region]; r != "" {
		cfg.Region = r
	} else if r := props[io.S3ClientRegion]; r != "" {
		cfg.Region = r
	}

	// A complete explicit key pair overrides the credentials.
	if props[io.S3AccessKeyID] != "" && props[io.S3SecretAccessKey] != "" {
		cfg.Credentials = credentials.NewStaticCredentialsProvider(
			props[io.S3AccessKeyID], props[io.S3SecretAccessKey], props[io.S3SessionToken],
		)
	}

	if remoteSigningEnabled(props) {
		cfg.Credentials = aws.AnonymousCredentials{}
	}

	return &cfg, nil
}

func createS3Bucket(ctx context.Context, parsed *url.URL, props map[string]string) (*blob.Bucket, *s3.Client, error) {
	awscfg, err := resolveS3AWSConfig(ctx, props)
	if err != nil {
		return nil, nil, err
	}

	if awscfg.HTTPClient == nil {
		awscfg.HTTPClient = defaultS3HTTPClient
	} else if b, ok := awscfg.HTTPClient.(*awshttp.BuildableClient); ok {
		// The SDK clones a BuildableClient's transport for non-legacy defaults
		// modes, and a CA bundle makes LoadDefaultConfig build a new client on
		// every call, so hand it a frozen shared client.
		if awsconfig.FromContext(ctx) == nil {
			key, proxyURL, _, err := s3HTTPClientKeyFromProps(props)
			if err != nil {
				return nil, nil, err
			}
			var roots *x509.CertPool
			if tlsCfg := b.GetTransport().TLSClientConfig; tlsCfg != nil {
				roots = tlsCfg.RootCAs
			}
			awscfg.HTTPClient = sharedS3HTTPClient(key, proxyURL, roots).frozen
		} else if shared := findSharedS3HTTPClient(b); shared != nil {
			awscfg.HTTPClient = shared.frozen
		}
	}

	if remoteSigningEnabled(props) {
		if err := configureRemoteSigning(ctx, props, awscfg); err != nil {
			return nil, nil, err
		}
	}

	endpoint, ok := props[io.S3EndpointURL]
	if !ok {
		endpoint = os.Getenv("AWS_S3_ENDPOINT")
	}

	compatMode := s3CompatModeEnabled(props)

	client := s3.NewFromConfig(*awscfg, func(o *s3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
		if compatMode {
			// Compat mode trades checksums for interoperability: endpoints such as
			// GCS's S3 interop layer reject the x-amz-checksum-* family outright, so
			// no request checksum is sent on object writes and any caller-supplied
			// digest is silently dropped (see clearS3WriteChecksumFields).
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
			o.APIOptions = append(o.APIOptions, stripS3InputChecksumAlgorithm)
			o.APIOptions = append(o.APIOptions, stripGCSIncompatibleSignedHeaders)
		}
		if remoteSigningEnabled(props) {
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
			o.APIOptions = append(o.APIOptions, disableRemoteSigningUploadChecksums)
			applyRemoteSigningOptions(o)
		}
		o.UsePathStyle = resolveUsePathStyle(endpoint, props)
		o.DisableLogOutputChecksumValidationSkipped = true
	})

	// Create a *blob.Bucket.
	var bucketOpts *s3blob.Options
	if remoteSigningEnabled(props) {
		bucketOpts = &s3blob.Options{RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired}
	}
	bucket, err := s3blob.OpenBucketV2(ctx, client, parsed.Host, bucketOpts)
	if err != nil {
		return nil, nil, err
	}

	return bucket, client, nil
}

func s3WriterOptions(props map[string]string) (*blob.WriterOptions, error) {
	v, ok := props[io.S3MultipartNumThreads]
	if !ok {
		return &blob.WriterOptions{}, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		return nil, fmt.Errorf("invalid %s %q: must be a positive integer", io.S3MultipartNumThreads, v)
	}

	return &blob.WriterOptions{MaxConcurrency: n}, nil
}

// awsChecksumSetupInputContextID is the ID of the SDK middleware that records
// which input checksum algorithm the SDK should compute for itself. That context
// value drives the SDK-computed checksum: the x-amz-checksum-* header it derives
// from the payload, the x-amz-trailer and aws-chunked framing, and the
// STREAMING- payload hash.
//
// It does not cover checksums the caller supplies up front. The modeled
// Checksum* input fields are bound directly to x-amz-checksum-* headers by the
// serializers without consulting this context, so they have to be cleared on the
// input as well (see clearS3WriteChecksumFields).
const awsChecksumSetupInputContextID = "AWSChecksum:SetupInputContext"

// clearS3WriteChecksumFields zeroes every input field the S3 serializers bind to
// a forbidden checksum header on the object write shapes, and reports whether
// the input was one of those shapes.
//
// The field sets differ per shape and are taken from the s3 v1.106.0 input
// structs and their awsRestxml_serializeOpHttpBindings*Input serializers:
// PutObjectInput and UploadPartInput carry ChecksumAlgorithm (bound to
// x-amz-sdk-checksum-algorithm) plus the precomputed digests, but no
// ChecksumType; CreateMultipartUploadInput carries only ChecksumAlgorithm (bound
// to x-amz-checksum-algorithm) and ChecksumType; CompleteMultipartUploadInput
// carries the precomputed digests and ChecksumType but no ChecksumAlgorithm.
//
// Per-part checksums inside CompleteMultipartUploadInput.MultipartUpload.Parts
// are deliberately left alone: awsRestxml_serializeDocumentCompletedPart writes
// them as XML elements in the request body, not as headers, so they are a
// legitimate part of the completion request and clearing them could invalidate
// it.
//
// Note that this discards caller-supplied checksums silently: in compat mode a
// precomputed digest passed on an object write (for example via s3blob's
// BeforeWrite hook) is dropped rather than sent. Failing loudly instead is not
// an option here, because by the time this middleware runs there is no way to
// tell a value the caller set deliberately from one the SDK or the S3 transfer
// manager injected on its own; erroring out would break ordinary writes. The
// endpoint would reject the header anyway, so dropping it is what makes the
// write succeed.
//
// It also reports whether the input was one of the object write shapes, so
// callers that need that classification do not duplicate the type switch.
func clearS3WriteChecksumFields(params any) bool {
	switch v := params.(type) {
	case *s3.PutObjectInput:
		v.ChecksumAlgorithm = ""
		v.ChecksumCRC32, v.ChecksumCRC32C, v.ChecksumCRC64NVME = nil, nil, nil
		v.ChecksumMD5, v.ChecksumSHA1, v.ChecksumSHA256, v.ChecksumSHA512 = nil, nil, nil, nil
		v.ChecksumXXHASH128, v.ChecksumXXHASH3, v.ChecksumXXHASH64 = nil, nil, nil
	case *s3.UploadPartInput:
		v.ChecksumAlgorithm = ""
		v.ChecksumCRC32, v.ChecksumCRC32C, v.ChecksumCRC64NVME = nil, nil, nil
		v.ChecksumMD5, v.ChecksumSHA1, v.ChecksumSHA256, v.ChecksumSHA512 = nil, nil, nil, nil
		v.ChecksumXXHASH128, v.ChecksumXXHASH3, v.ChecksumXXHASH64 = nil, nil, nil
	case *s3.CreateMultipartUploadInput:
		v.ChecksumAlgorithm = ""
		v.ChecksumType = ""
	case *s3.CompleteMultipartUploadInput:
		v.ChecksumType = ""
		v.ChecksumCRC32, v.ChecksumCRC32C, v.ChecksumCRC64NVME = nil, nil, nil
		v.ChecksumMD5, v.ChecksumSHA1, v.ChecksumSHA256, v.ChecksumSHA512 = nil, nil, nil, nil
		v.ChecksumXXHASH128, v.ChecksumXXHASH3, v.ChecksumXXHASH64 = nil, nil, nil
	default:
		return false
	}

	return true
}

// suppressS3WriteChecksumSetup replaces the SDK's checksum setup middleware for
// object write operations. It keeps that middleware's ID and stack position, so
// for every other operation (including ones S3 requires a checksum for, such as
// DeleteObjects) the original behavior is delegated to unchanged.
//
// Setting s3.Options.RequestChecksumCalculation to WhenRequired is not enough on
// its own: the S3 transfer manager overrides that option per call with its own
// Options.RequestChecksumCalculation, which defaults to WhenSupported, so the
// SDK re-adds a default CRC32 checksum even in compat mode.
type suppressS3WriteChecksumSetup struct {
	original smithymiddleware.InitializeMiddleware
}

func (m *suppressS3WriteChecksumSetup) ID() string {
	return awsChecksumSetupInputContextID
}

func (m *suppressS3WriteChecksumSetup) HandleInitialize(
	ctx context.Context, in smithymiddleware.InitializeInput, next smithymiddleware.InitializeHandler,
) (smithymiddleware.InitializeOutput, smithymiddleware.Metadata, error) {
	// clearS3WriteChecksumFields both classifies the input and clears it, which
	// keeps the list of object write shapes in one place. Calling it here as well
	// as from the clearing middleware is harmless: it only zeroes fields, so it is
	// idempotent no matter which of the two runs first.
	if clearS3WriteChecksumFields(in.Parameters) {
		// Skip the SDK setup entirely: with no algorithm on the context, the
		// compute middleware is a no-op and the request carries no SDK-computed
		// checksum.
		return next.HandleInitialize(ctx, in)
	}

	if m.original != nil {
		return m.original.HandleInitialize(ctx, in, next)
	}

	return next.HandleInitialize(ctx, in)
}

func stripS3InputChecksumAlgorithm(stack *smithymiddleware.Stack) error {
	// Clear caller-supplied checksum fields for every operation. This cannot be
	// folded into the swap below: CreateMultipartUpload and CompleteMultipartUpload
	// register no checksum setup middleware at all in s3 v1.106.0, so the swap
	// never happens for them, yet both bind checksum inputs to headers.
	clearInput := smithymiddleware.InitializeMiddlewareFunc(
		"iceberg-go/strip-s3-input-checksum-algorithm",
		func(ctx context.Context, in smithymiddleware.InitializeInput, next smithymiddleware.InitializeHandler) (smithymiddleware.InitializeOutput, smithymiddleware.Metadata, error) {
			clearS3WriteChecksumFields(in.Parameters)

			return next.HandleInitialize(ctx, in)
		},
	)
	if err := stack.Initialize.Add(clearInput, smithymiddleware.Before); err != nil {
		return err
	}

	// Additionally suppress the SDK's own computed checksum on write operations
	// that do set up a checksum context (PutObject, UploadPart). A missing
	// middleware is expected for the operations noted above, so it is not an error.
	suppress := &suppressS3WriteChecksumSetup{}
	if original, err := stack.Initialize.Swap(awsChecksumSetupInputContextID, suppress); err == nil {
		suppress.original = original
	}

	return nil
}

// SDK-internal headers GCS's S3 interop endpoint rejects in the SigV4 signed set; removing
// them before signing (all ops, reads included) avoids SignatureDoesNotMatch.
var gcsIncompatibleSignedHeaders = []string{
	"Amz-Sdk-Invocation-Id",
	"Amz-Sdk-Request",
	"Accept-Encoding",
}

// stripGCSIncompatibleSignedHeaders removes those headers before signing, then re-adds
// Accept-Encoding: identity after signing so it's on the wire but unsigned (no gzip, GCS-safe).
func stripGCSIncompatibleSignedHeaders(stack *smithymiddleware.Stack) error {
	strip := smithymiddleware.FinalizeMiddlewareFunc(
		"iceberg-go/strip-gcs-incompatible-signed-headers",
		func(ctx context.Context, in smithymiddleware.FinalizeInput, next smithymiddleware.FinalizeHandler) (smithymiddleware.FinalizeOutput, smithymiddleware.Metadata, error) {
			if req, ok := in.Request.(*smithyhttp.Request); ok {
				for _, h := range gcsIncompatibleSignedHeaders {
					req.Header.Del(h)
				}
			}

			return next.HandleFinalize(ctx, in)
		},
	)

	restore := smithymiddleware.FinalizeMiddlewareFunc(
		"iceberg-go/restore-accept-encoding-identity",
		func(ctx context.Context, in smithymiddleware.FinalizeInput, next smithymiddleware.FinalizeHandler) (smithymiddleware.FinalizeOutput, smithymiddleware.Metadata, error) {
			if req, ok := in.Request.(*smithyhttp.Request); ok {
				req.Header.Set("Accept-Encoding", "identity")
			}

			return next.HandleFinalize(ctx, in)
		},
	)

	if err := stack.Finalize.Insert(strip, "Signing", smithymiddleware.Before); err != nil {
		if err := stack.Finalize.Add(strip, smithymiddleware.Before); err != nil {
			return err
		}
	}
	if err := stack.Finalize.Insert(restore, "Signing", smithymiddleware.After); err != nil {
		if err := stack.Finalize.Add(restore, smithymiddleware.After); err != nil {
			return err
		}
	}

	return nil
}

func s3CompatModeEnabled(props map[string]string) bool {
	if v, ok := props[io.S3CompatMode]; ok {
		if enabled, err := strconv.ParseBool(v); err == nil {
			return enabled
		}
	}

	return false
}
