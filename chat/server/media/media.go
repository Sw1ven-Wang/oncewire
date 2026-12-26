// Package media defines an interface which must be implemented by media upload/download handlers.
package media

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strings"
	"time"

	"slices"

	"github.com/tinode/chat/server/store/types"
)

// Errors returned by ChunkedHandler implementations.
var (
	ErrChunkInvalid          = errors.New("chunk size or checksum mismatch")
	ErrChunkChecksumMismatch = errors.New("merged file checksum mismatch")
)

// ChunkLostError reports a committed chunk which is absent or incomplete.
type ChunkLostError struct{ Index int }

func (e *ChunkLostError) Error() string { return "chunk lost" }

// ChunkedHandler is an optional interface implemented by media handlers
// that support resumable chunked uploads on shared storage.
type ChunkedHandler interface {
	// ChunkedCORSHeaders returns CORS headers and optional terminating status (e.g. 204 on OPTIONS).
	ChunkedCORSHeaders(method string, reqHeader http.Header) (http.Header, int)
	// WriteChunk streams a chunk to staging storage, verifies exact size and SHA-256,
	// and places it at its content-addressed chunk path.
	WriteChunk(uploadID string, chunkIdx int, expectedSize, maxChunkSize int64, expectedSHA256 string, r io.Reader) (string, error)
	// RemoveChunkFile removes a specific content-addressed chunk file.
	RemoveChunkFile(uploadID string, chunkIdx int, sha256Hex string) error
	// MergeChunks streams committed chunks into a temporary merged file (<= 1 MiB RAM),
	// verifies total size and SHA-256, and returns the temp file path and up to 512 sniffed head bytes.
	MergeChunks(uploadID string, mergeEpoch int, parts []types.ChunkPart, expectedSize int64, expectedSHA256 string, onProgress func() error) (tmpPath string, head []byte, err error)
	// FinalizeMerged computes Location/ETag/URL for fdef, invokes startUpload, and atomically moves tmpPath into place.
	FinalizeMerged(tmpPath string, fdef *types.FileDef, startUpload func(*types.FileDef) error) (string, error)
	// RemoveStagingDir deletes all staged files for uploadID.
	RemoveStagingDir(uploadID string) error
	// ListStagingDirs returns upload IDs currently present in the staging root directory.
	ListStagingDirs() ([]string, error)
	// CleanSessionOrphans deletes stale temp files and unreferenced chunk files in an active session directory.
	CleanSessionOrphans(uploadID string, activeEpoch int, validParts map[int]string, minAge time.Duration) error
}

// ReadSeekCloser must be implemented by the media being downloaded.
type ReadSeekCloser interface {
	io.Reader
	io.Seeker
	io.Closer
}

// Handler is an interface which must be implemented by media handlers (uploaders-downloaders).
type Handler interface {
	// Init initializes the media upload handler.
	Init(jsconf string) error

	// Headers checks if the handler wants to provide additional HTTP headers for the request.
	// It could be CORS headers, redirect to serve files from another URL, cache-control headers.
	// It returns headers as a map, HTTP status code to stop processing or 0 to continue, error.
	Headers(method string, url *url.URL, headers http.Header, serve bool, fid types.Uid) (http.Header, int, error)

	// Upload processes request for file upload. Returns file URL, file size, error.
	Upload(fdef *types.FileDef, file io.Reader) (string, int64, error)

	// Download processes request for file download.
	Download(fid types.Uid) (*types.FileDef, ReadSeekCloser, error)

	// Delete deletes file from storage.
	Delete(locations []string) error

	// GetIdFromUrl extracts file ID from download URL.
	GetIdFromUrl(url string) types.Uid
}

type AllowedOrigin struct {
	Origin      string
	URL         url.URL
	HostParts   []string
	HasWildcard bool
}

// IsOriginAllowed reports whether origin is permitted by the given allowlist.
// An empty allowlist means all origins are allowed.
// A missing Origin header (empty string) is always allowed (non-browser client).
func IsOriginAllowed(allowed []AllowedOrigin, origin string) bool {
	if origin == "" {
		return true
	}
	if len(allowed) == 0 {
		return true
	}
	return matchCORSOrigin(allowed, origin) != ""
}

var fileNamePattern = regexp.MustCompile(`^[-_A-Za-z0-9]+`)

// GetIdFromUrl is a helper method for extracting file ID from a URL.
func GetIdFromUrl(url, serveUrl string) types.Uid {
	dir, fname := path.Split(path.Clean(url))

	if dir != "" && dir != serveUrl {
		return types.ZeroUid
	}

	return types.ParseUid(fileNamePattern.FindString(fname))
}

// ParseCORSAllow pre-parses allowed origins from the configuration.
func ParseCORSAllow(allowed []string) ([]AllowedOrigin, error) {
	if len(allowed) == 0 {
		return nil, nil
	}

	result := make([]AllowedOrigin, 0, len(allowed))
	for _, val := range allowed {
		parsed := AllowedOrigin{Origin: val}
		switch val {
		case "*":
			if len(allowed) > 1 {
				return nil, errors.New("wildcard origin '*' must be the only entry")
			}
			parsed.HasWildcard = true
		case "":
			if len(allowed) > 1 {
				return nil, errors.New("empty allowed origin '' must be the only entry")
			}
			// Empty string means no origin allowed - no URL parsing needed
			parsed.HasWildcard = false
		default:
			u, err := url.ParseRequestURI(val)
			if err != nil {
				return nil, err
			}
			parsed.HostParts = strings.Split(u.Hostname(), ".")
			parsed.URL = *u
			parsed.HasWildcard = strings.Contains(u.Hostname(), "*")
		}
		result = append(result, parsed)
	}
	return result, nil
}

// matchCORSOrigin compares origin from the HTTP request to a list of allowed origins.
func matchCORSOrigin(allowed []AllowedOrigin, origin string) string {
	if len(allowed) == 0 {
		// Not configured
		return ""
	}

	if origin == "" && allowed[0].Origin != "*" {
		// Request has no Origin header and "*" (any origin) not allowed.
		return ""
	}

	if allowed[0].Origin == "*" {
		if origin == "" {
			return "*"
		}
		return origin
	}

	// Check for empty string in allowed origins - this means no origin is allowed.
	if allowed[0].Origin == "" {
		return ""
	}

	originUrl, err := url.ParseRequestURI(origin)
	if err != nil {
		return ""
	}
	originParts := strings.Split(originUrl.Hostname(), ".")

	for _, val := range allowed {
		if val.Origin == origin {
			return origin
		}

		if !val.HasWildcard ||
			originUrl.Scheme != val.URL.Scheme ||
			originUrl.Port() != val.URL.Port() ||
			len(originParts) != len(val.HostParts) {
			continue
		}

		matched := true
		for i, part := range val.HostParts {
			if part == "*" {
				continue
			}
			if part != originParts[i] {
				matched = false
				break
			}
		}
		if matched {
			return origin
		}
	}

	return ""
}

// allowMethods must be in UPPERCASE.
func matchCORSMethod(allowMethods []string, method string) bool {
	if method == "" {
		// Request has no Method header.
		return false
	}

	return slices.Contains(allowMethods, strings.ToUpper(method))
}

// CORSHandler is the default CORS processor for use by media handlers. It adds CORS headers to
// preflight OPTIONS requests, Vary & Access-Control-Allow-Origin headers to all responses.
func CORSHandler(method string, reqHeader http.Header, allowedOrigins []AllowedOrigin, serve bool) (http.Header, int) {
	var allowMethods []string
	if serve {
		allowMethods = []string{http.MethodGet, http.MethodHead, http.MethodOptions}
	} else {
		allowMethods = []string{http.MethodPost, http.MethodPut, http.MethodHead, http.MethodOptions}
	}
	return CORSHandlerWithMethods(method, reqHeader, allowedOrigins, allowMethods)
}

// CORSHandlerWithMethods processes CORS headers for a custom list of allowed HTTP methods.
func CORSHandlerWithMethods(method string, reqHeader http.Header, allowedOrigins []AllowedOrigin, allowMethods []string) (http.Header, int) {
	respHeader := map[string][]string{
		// Always add Vary because of possible intermediate caches.
		"Vary": {"Origin", "Access-Control-Request-Method, Access-Control-Request-Headers"},
	}

	origin := reqHeader.Get("Origin")

	allowedOrigin := matchCORSOrigin(allowedOrigins, origin)
	if acMethod := reqHeader.Get("Access-Control-Request-Method"); method == http.MethodOptions && acMethod != "" {
		// Preflight request.

		if allowedOrigin == "" {
			return respHeader, http.StatusNoContent
		}

		if !matchCORSMethod(allowMethods, acMethod) {
			// CORS policy does not allow this method.
			return respHeader, http.StatusNoContent
		}

		respHeader["Access-Control-Allow-Headers"] = []string{"*"}
		respHeader["Access-Control-Allow-Credentials"] = []string{"true"}
		respHeader["Access-Control-Allow-Methods"] = []string{strings.Join(allowMethods, ", ")}
		respHeader["Access-Control-Max-Age"] = []string{"86400"}
		respHeader["Access-Control-Allow-Origin"] = []string{allowedOrigin}

		return respHeader, http.StatusNoContent
	}

	// Regular request, not a preflight.

	if allowedOrigin != "" {
		// Returning Origin from the actual request instead of '*', otherwise there could be an issue with Credentials.
		respHeader["Access-Control-Allow-Origin"] = []string{origin}
	}

	return respHeader, 0
}
