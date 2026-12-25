// Package registry implements a Confluent Schema Registry compliant client.
//
// See the Confluent Schema Registry docs for an understanding of the
// API: https://docs.confluent.io/current/schema-registry/docs/api.html
package registry

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/iqhive/avro/v2"
)

const contentType = "application/vnd.schemaregistry.v1+json"

// Registry represents a schema registry.
type Registry interface {
	// GetSchema returns the schema with the given id.
	GetSchema(ctx context.Context, id int) (avro.Schema, error)

	// DeleteSubject delete subject.
	DeleteSubject(ctx context.Context, subject string) ([]int, error)

	// GetSubjects gets the registry subjects.
	GetSubjects(ctx context.Context) ([]string, error)

	// GetVersions gets the schema versions for a subject.
	GetVersions(ctx context.Context, subject string) ([]int, error)

	// GetSchemaByVersion gets the schema by version.
	GetSchemaByVersion(ctx context.Context, subject string, version int) (avro.Schema, error)

	// GetLatestSchema gets the latest schema for a subject.
	GetLatestSchema(ctx context.Context, subject string) (avro.Schema, error)

	// GetSchemaInfo gets the schema and schema metadata for a subject and version.
	GetSchemaInfo(ctx context.Context, subject string, version int) (SchemaInfo, error)

	// GetLatestSchemaInfo gets the latest schema and schema metadata for a subject.
	GetLatestSchemaInfo(ctx context.Context, subject string) (SchemaInfo, error)

	// CreateSchema creates a schema in the registry, returning the schema id.
	CreateSchema(ctx context.Context, subject, schema string, references ...SchemaReference) (int, avro.Schema, error)

	// IsRegistered determines if the schema is registered.
	IsRegistered(ctx context.Context, subject, schema string) (int, avro.Schema, error)

	// IsRegisteredWithRefs determines if the schema is registered, with optional referenced schemas.
	IsRegisteredWithRefs(ctx context.Context, subject, schema string, refs ...SchemaReference) (int, avro.Schema, error)

	// IsCompatible determines if the schema is compatible with all schemas in the subject.
	IsCompatible(ctx context.Context, subject, schema string) (bool, error)

	// IsCompatibleWithRefs determines if the schema is compatible with all schemas in the subject,
	// with optional referenced schemas.
	IsCompatibleWithRefs(ctx context.Context, subject, schema string, refs ...SchemaReference) (bool, error)
}

type schemaPayload struct {
	Schema     string            `json:"schema"`
	References []SchemaReference `json:"references,omitempty"`
}

// SchemaReference represents a schema reference: the version of Subject that
// defines the type that a schema names as Name, its full name.
type SchemaReference struct {
	Name    string `json:"name"`
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

type idPayload struct {
	ID int `json:"id"`
}

type credentials struct {
	username string
	password string
}

type schemaInfoPayload struct {
	Schema     string            `json:"schema"`
	References []SchemaReference `json:"references"`
	ID         int               `json:"id"`
	Version    int               `json:"version"`
	Metadata   schemaMetadata    `json:"metadata"`
}

type schemaMetadata struct {
	Properties map[string]string `json:"properties"`
}

// SchemaInfo represents a schema and metadata information.
type SchemaInfo struct {
	Schema   avro.Schema
	ID       int
	Version  int
	Metadata SchemaMetadata
}

// IDBytes returns 4 bytes that represent the schema ID.
func (s SchemaInfo) IDBytes() []byte {
	result := make([]byte, 4)
	binary.BigEndian.PutUint32(result, uint32(s.ID))
	return result
}

// SchemaMetadata represents the schema metadata.
type SchemaMetadata struct {
	Properties map[string]string
}

var defaultClient = &http.Client{
	Transport: &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 90 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout: 3 * time.Second,
		IdleConnTimeout:     90 * time.Second,
	},
	Timeout: 10 * time.Second,
}

// ClientFunc is a function used to customize the Client.
type ClientFunc func(*Client)

// WithHTTPClient sets the http client to make requests with.
func WithHTTPClient(client *http.Client) ClientFunc {
	return func(c *Client) {
		c.client = client
	}
}

// WithBasicAuth sets the credentials to perform http basic auth.
func WithBasicAuth(username, password string) ClientFunc {
	return func(c *Client) {
		c.creds = credentials{username: username, password: password}
	}
}

// WithSchemaCache sets the cache that the client parses schemas in. By default
// each client has a cache of its own, so that a registry's schemas neither
// replace the types that the application has parsed nor use them. Set
// avro.DefaultSchemaCache to share types with avro.Parse, for a registry that
// is trusted to define them.
//
// Only a schema that lists no references takes types from the cache. One that
// does list some takes its types from them, and is added to the cache with
// them.
func WithSchemaCache(cache *avro.SchemaCache) ClientFunc {
	return func(c *Client) {
		c.schemaCache = cache
	}
}

// Client is an HTTP registry client.
//
// A schema that names types of other subjects is built from the versions that
// it references, each built from the versions that it references in turn. The
// client gets them from the registry with every request that returns such a
// schema, so it must be allowed to read their subjects.
//
// Avro allows a name one definition in a schema, so a schema whose references
// put two unlike versions of a type in it is an error. The two may differ in
// docs, defaults, aliases, a field's sort order and other properties. They may
// not differ in a logical type, its precision or its scale, even where they
// encode alike.
type Client struct {
	client *http.Client
	base   *url.URL

	creds credentials

	cache       sync.Map // map[int]avro.Schema
	schemaCache *avro.SchemaCache
}

// pathSegment escapes a subject as one segment of a request path. Joined
// unescaped, a "/", "?" or "#" in it, or a ".." that a URL takes for a step
// up, sent the request to another endpoint.
func pathSegment(s string) string {
	if s == "." || s == ".." {
		return strings.ReplaceAll(s, ".", "%2E")
	}
	return url.PathEscape(s)
}

// NewClient creates a schema registry Client with the given base url.
func NewClient(baseURL string, opts ...ClientFunc) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, err
	}
	if !strings.HasSuffix(u.Path, "/") {
		u.Path += "/"
	}

	c := &Client{
		client: defaultClient,
		base:   u,
	}

	for _, opt := range opts {
		opt(c)
	}
	if c.schemaCache == nil {
		c.schemaCache = &avro.SchemaCache{}
	}

	return c, nil
}

// parse parses text, a schema that lists refs. Its subject is empty when it is
// not known.
func (c *Client) parse(ctx context.Context, subject, text string, refs []SchemaReference) (avro.Schema, error) {
	if len(refs) == 0 {
		schema, err := avro.ParseWithCache(text, "", c.schemaCache)
		if err != nil {
			return nil, fmt.Errorf(
				"%w (a type that the schema neither defines nor references has to be in the cache of registry.WithSchemaCache)", err,
			)
		}
		return schema, nil
	}

	// A schema that defines every type it names needs none of its references.
	// Parsing shows that only if no type in it has an alias: the parser finds a
	// type by an alias too, where Avro has the name stand for a referenced type.
	parsed, types, err := parseWith(text, nil)
	if err != nil || parsed.hasAlias() {
		r := resolver{client: c, met: map[SchemaReference]*reference{}}
		var resolved []*reference
		if resolved, err = r.resolve(ctx, subject, refs); err != nil {
			return nil, err
		}
		if parsed, types, err = parseWith(text, resolved); err != nil {
			return nil, fmt.Errorf("parsing with the types of its references: %w", err)
		}
	}
	c.schemaCache.AddAll(types)
	return parsed.schema, nil
}

// GetSchema returns the schema with the given id.
//
// GetSchema will cache the schema in memory after it is successfully returned,
// allowing it to be used efficiently in a high load situation.
func (c *Client) GetSchema(ctx context.Context, id int) (avro.Schema, error) {
	if schema, ok := c.cache.Load(id); ok {
		return schema.(avro.Schema), nil
	}

	var resp schemaPayload
	p := path.Join("schemas", "ids", strconv.Itoa(id))
	if err := c.request(ctx, http.MethodGet, p, nil, &resp); err != nil {
		return nil, err
	}

	schema, err := c.parse(ctx, "", resp.Schema, resp.References)
	if err != nil {
		return nil, err
	}

	c.cache.Store(id, schema)

	return schema, nil
}

// GetSubjects gets the registry subjects.
func (c *Client) GetSubjects(ctx context.Context) ([]string, error) {
	var subjects []string
	if err := c.request(ctx, http.MethodGet, "subjects", nil, &subjects); err != nil {
		return nil, err
	}
	return subjects, nil
}

// DeleteSubject delete subject.
func (c *Client) DeleteSubject(ctx context.Context, subject string) ([]int, error) {
	var versions []int
	p := "subjects/" + pathSegment(subject)
	if err := c.request(ctx, http.MethodDelete, p, nil, &versions); err != nil {
		return nil, err
	}

	return versions, nil
}

// GetVersions gets the schema versions for a subject.
func (c *Client) GetVersions(ctx context.Context, subject string) ([]int, error) {
	var versions []int
	p := "subjects/" + pathSegment(subject) + "/versions"
	if err := c.request(ctx, http.MethodGet, p, nil, &versions); err != nil {
		return nil, err
	}
	return versions, nil
}

// GetSchemaByVersion gets the schema by version.
func (c *Client) GetSchemaByVersion(ctx context.Context, subject string, version int) (avro.Schema, error) {
	var resp schemaPayload
	p := "subjects/" + pathSegment(subject) + "/versions/" + strconv.Itoa(version)
	if err := c.request(ctx, http.MethodGet, p, nil, &resp); err != nil {
		return nil, err
	}
	return c.parse(ctx, subject, resp.Schema, resp.References)
}

// GetLatestSchema gets the latest schema for a subject.
func (c *Client) GetLatestSchema(ctx context.Context, subject string) (avro.Schema, error) {
	var resp schemaPayload
	p := "subjects/" + pathSegment(subject) + "/versions/latest"
	if err := c.request(ctx, http.MethodGet, p, nil, &resp); err != nil {
		return nil, err
	}
	return c.parse(ctx, subject, resp.Schema, resp.References)
}

// GetSchemaInfo gets the schema and schema metadata for a subject and version.
func (c *Client) GetSchemaInfo(ctx context.Context, subject string, version int) (SchemaInfo, error) {
	return c.schemaInfo(ctx, subject, strconv.Itoa(version))
}

// GetLatestSchemaInfo gets the latest schema and schema metadata for a subject.
func (c *Client) GetLatestSchemaInfo(ctx context.Context, subject string) (SchemaInfo, error) {
	return c.schemaInfo(ctx, subject, "latest")
}

func (c *Client) schemaInfo(ctx context.Context, subject, version string) (SchemaInfo, error) {
	var resp schemaInfoPayload
	p := "subjects/" + pathSegment(subject) + "/versions/" + version
	if err := c.request(ctx, http.MethodGet, p, nil, &resp); err != nil {
		return SchemaInfo{}, err
	}

	schema, err := c.parse(ctx, subject, resp.Schema, resp.References)
	return SchemaInfo{
		Schema:   schema,
		ID:       resp.ID,
		Version:  resp.Version,
		Metadata: SchemaMetadata{Properties: resp.Metadata.Properties},
	}, err
}

// CreateSchema creates a schema in the registry, returning the schema id.
//
// An error that comes with an id is not the registry's refusal: the schema is
// registered, and the client could not get its references or parse it.
func (c *Client) CreateSchema(
	ctx context.Context,
	subject, schema string,
	references ...SchemaReference,
) (int, avro.Schema, error) {
	var resp idPayload
	req := schemaPayload{Schema: schema, References: references}
	p := "subjects/" + pathSegment(subject) + "/versions"
	if err := c.request(ctx, http.MethodPost, p, req, &resp); err != nil {
		return 0, nil, err
	}

	sch, err := c.parse(ctx, subject, schema, references)
	return resp.ID, sch, err
}

// IsRegistered determines if the schema is registered.
func (c *Client) IsRegistered(ctx context.Context, subject, schema string) (int, avro.Schema, error) {
	return c.IsRegisteredWithRefs(ctx, subject, schema)
}

// IsRegisteredWithRefs determines if the schema is registered, with optional referenced schemas.
//
// An error that comes with an id is one that CreateSchema describes.
func (c *Client) IsRegisteredWithRefs(
	ctx context.Context,
	subject, schema string,
	references ...SchemaReference,
) (int, avro.Schema, error) {
	var resp idPayload
	req := schemaPayload{Schema: schema, References: references}
	if err := c.request(ctx, http.MethodPost, "subjects/"+pathSegment(subject), req, &resp); err != nil {
		return 0, nil, err
	}

	sch, err := c.parse(ctx, subject, schema, references)
	return resp.ID, sch, err
}

type isCompatibleResponse struct {
	IsCompatible bool `json:"is_compatible"`
}

// IsCompatible determines if the schema is compatible with all schemas in the subject.
func (c *Client) IsCompatible(ctx context.Context, subject, schema string) (bool, error) {
	return c.IsCompatibleWithRefs(ctx, subject, schema)
}

// IsCompatibleWithRefs determines if the schema is compatible with all schemas in the subject,
// with optional referenced schemas.
func (c *Client) IsCompatibleWithRefs(
	ctx context.Context,
	subject,
	schema string,
	references ...SchemaReference,
) (bool, error) {
	req := schemaPayload{Schema: schema, References: references}
	reqPath := "compatibility/subjects/" + pathSegment(subject) + "/versions"
	var resp isCompatibleResponse
	if err := c.request(ctx, http.MethodPost, reqPath, req, &resp); err != nil {
		return false, err
	}
	return resp.IsCompatible, nil
}

// Compatibility levels.
const (
	BackwardCL           string = "BACKWARD"
	BackwardTransitiveCL string = "BACKWARD_TRANSITIVE"
	ForwardCL            string = "FORWARD"
	ForwardTransitiveCL  string = "FORWARD_TRANSITIVE"
	FullCL               string = "FULL"
	FullTransitiveCL     string = "FULL_TRANSITIVE"
	NoneCL               string = "NONE"
)

func validateCompatibilityLevel(lvl string) error {
	switch lvl {
	case BackwardCL, BackwardTransitiveCL, ForwardCL, ForwardTransitiveCL, FullCL, FullTransitiveCL, NoneCL:
		return nil
	default:
		return fmt.Errorf("invalid compatibility level %s", lvl)
	}
}

type compatPayload struct {
	Compatibility string `json:"compatibility"`
}

// SetGlobalCompatibilityLevel sets the global compatibility level of the registry.
func (c *Client) SetGlobalCompatibilityLevel(ctx context.Context, lvl string) error {
	if err := validateCompatibilityLevel(lvl); err != nil {
		return err
	}

	req := compatPayload{Compatibility: lvl}
	return c.request(ctx, http.MethodPut, "config", req, nil)
}

// SetCompatibilityLevel sets the compatibility level of a subject.
func (c *Client) SetCompatibilityLevel(ctx context.Context, subject, lvl string) error {
	if err := validateCompatibilityLevel(lvl); err != nil {
		return err
	}

	req := compatPayload{Compatibility: lvl}
	return c.request(ctx, http.MethodPut, "config/"+pathSegment(subject), req, nil)
}

// GetGlobalCompatibilityLevel gets the global compatibility level.
func (c *Client) GetGlobalCompatibilityLevel(ctx context.Context) (string, error) {
	var resp compatPayload
	if err := c.request(ctx, http.MethodGet, "config", nil, &resp); err != nil {
		return "", err
	}
	return resp.Compatibility, nil
}

// GetCompatibilityLevel gets the compatibility level of a subject.
func (c *Client) GetCompatibilityLevel(ctx context.Context, subject string) (string, error) {
	var resp compatPayload
	if err := c.request(ctx, http.MethodGet, "config/"+pathSegment(subject), nil, &resp); err != nil {
		return "", err
	}
	return resp.Compatibility, nil
}

func (c *Client) request(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		body = bytes.NewReader(b)
	}

	// These errors are not possible as we have already parse the base URL.
	u, _ := c.base.Parse(path)
	req, _ := http.NewRequestWithContext(ctx, method, u.String(), body)
	req.Header.Set("Content-Type", contentType)

	if len(c.creds.username) > 0 || len(c.creds.password) > 0 {
		req.SetBasicAuth(c.creds.username, c.creds.password)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("could not perform request: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= http.StatusBadRequest {
		err := Error{StatusCode: resp.StatusCode}
		_ = json.NewDecoder(resp.Body).Decode(&err)
		return err
	}

	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

// Error is returned by the registry when there is an error.
type Error struct {
	StatusCode int    `json:"-"`
	Code       int    `json:"error_code"`
	Message    string `json:"message"`
}

// Error returns the error message.
func (e Error) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return "registry error: " + strconv.Itoa(e.StatusCode)
}
