package api

// Webhook endpoints (/api/v1/webhooks). The signing secret is in the create
// and rotate responses and nowhere else; nothing here logs it, a webhook URL
// or a request body.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"time"
	"unicode/utf8"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// Webhook route patterns.
const (
	PathWebhooks      = "/api/v1/webhooks"
	PathWebhook       = "/api/v1/webhooks/{webhookId}"
	PathWebhookRotate = "/api/v1/webhooks/{webhookId}/rotate"
)

// ParamWebhookID is the webhook routes' path parameter name.
const ParamWebhookID = "webhookId"

// Webhook response types.
const (
	TypeWebhookList          = "webhook.list"
	TypeWebhookCreated       = "webhook.created"
	TypeWebhookInfo          = "webhook.info"
	TypeWebhookUpdated       = "webhook.updated"
	TypeWebhookDeleted       = "webhook.deleted"
	TypeWebhookSecretRotated = "webhook.secret_rotated"
)

// maxWebhookName is the longest webhook name, in characters.
const maxWebhookName = 100

// WebhookStore is the owner-scoped persistence the webhook handlers consume.
// *db.Store implements it.
type WebhookStore interface {
	CreateWebhook(ctx context.Context, p db.CreateWebhookParams) (db.Webhook, error)
	Webhooks(ctx context.Context, owner uuid.UUID) ([]db.Webhook, error)
	Webhook(ctx context.Context, owner uuid.UUID, id string) (db.Webhook, error)
	UpdateWebhook(ctx context.Context, owner uuid.UUID, id string, p db.UpdateWebhookParams) (db.Webhook, error)
	DeleteWebhook(ctx context.Context, owner uuid.UUID, id string) error
	RotateWebhookSecret(ctx context.Context, owner uuid.UUID, id, secret string) (db.Webhook, error)
}

var _ WebhookStore = (*db.Store)(nil)

// WebhookOptions configures the webhook handlers.
type WebhookOptions struct {
	// Store is the persistence. Required.
	Store WebhookStore
	// AllowPrivateTargets accepts URLs whose host is a private or loopback
	// address or a local name.
	AllowPrivateTargets bool
	// Logger receives operational failures. Nil discards them.
	Logger *slog.Logger
}

// WebhookHandlers serves the webhook routes.
type WebhookHandlers struct {
	store        WebhookStore
	allowPrivate bool
	logger       *slog.Logger
}

// NewWebhookHandlers validates options and returns the webhook handlers.
// Register their routes with [RegisterWebhooks].
func NewWebhookHandlers(options WebhookOptions) (*WebhookHandlers, error) {
	if options.Store == nil {
		return nil, errors.New("api: webhooks need a store")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &WebhookHandlers{store: options.Store, allowPrivate: options.AllowPrivateTargets, logger: logger}, nil
}

// RegisterWebhooks adds the webhook routes to mux. The server owns the
// middleware stack; all of them need a bearer identity.
func RegisterWebhooks(mux authz.Mux, h *WebhookHandlers) {
	mux.HandleFunc("GET "+PathWebhooks, h.list)
	mux.HandleFunc("POST "+PathWebhooks, h.create)
	mux.HandleFunc("GET "+PathWebhook, h.get)
	mux.HandleFunc("PATCH "+PathWebhook, h.update)
	mux.HandleFunc("DELETE "+PathWebhook, h.delete)
	mux.HandleFunc("POST "+PathWebhookRotate, h.rotate)
}

// Webhook is one registered endpoint on the wire. It has no secret member.
type Webhook struct {
	ID        string    `json:"id"`
	Name      *string   `json:"name"`
	URL       string    `json:"url"`
	Events    []string  `json:"events"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// WebhookListResponse is the GET /api/v1/webhooks response.
type WebhookListResponse struct {
	SuccessBase
	Webhooks []Webhook `json:"webhooks"`
}

// WebhookResponse carries one webhook without its secret.
type WebhookResponse struct {
	SuccessBase
	Webhook Webhook `json:"webhook"`
}

// WebhookSecretResponse answers create and rotate, the only responses with the
// signing secret.
type WebhookSecretResponse struct {
	SuccessBase
	Webhook Webhook `json:"webhook"`
	Secret  string  `json:"secret"`
}

// WebhookDeleteResponse answers a delete.
type WebhookDeleteResponse struct {
	SuccessBase
	ID string `json:"id"`
}

func webhookWire(w db.Webhook) Webhook {
	return Webhook{
		ID:        w.ID,
		Name:      w.Name,
		URL:       w.URL,
		Events:    w.Events,
		CreatedAt: w.CreatedAt.UTC(),
		UpdatedAt: w.UpdatedAt.UTC(),
	}
}

// create serves POST /api/v1/webhooks.
func (h *WebhookHandlers) create(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	body, apiErr := parseWebhookBody(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if coreJSONAbsent(body.URL) || coreJSONAbsent(body.Events) {
		apierr.WriteError(w, r, coreInvalidJSON("url and events are required"))
		return
	}
	params := db.CreateWebhookParams{Owner: owner}
	if !coreJSONAbsent(body.Name) {
		if params.Name, apiErr = parseWebhookName(body.Name, 1); apiErr != nil {
			apierr.WriteError(w, r, apiErr)
			return
		}
	}
	if params.URL, apiErr = h.parseURL(body.URL); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if params.Events, apiErr = parseWebhookEvents(body.Events); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	secret, err := webhooks.NewSecret()
	if err != nil {
		h.fail(w, r, "create webhook", err)
		return
	}
	params.Secret = secret
	hook, err := h.store.CreateWebhook(r.Context(), params)
	if err != nil {
		h.fail(w, r, "create webhook", err)
		return
	}
	writeWebhookSecret(w, http.StatusCreated, TypeWebhookCreated, hook, secret)
}

// list serves GET /api/v1/webhooks.
func (h *WebhookHandlers) list(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	rows, err := h.store.Webhooks(r.Context(), owner)
	if err != nil {
		h.fail(w, r, "list webhooks", err)
		return
	}
	out := make([]Webhook, len(rows))
	for i, row := range rows {
		out[i] = webhookWire(row)
	}
	apierr.Write(w, http.StatusOK, TypeWebhookList,
		WebhookListResponse{SuccessBase: success(TypeWebhookList), Webhooks: out})
}

// get serves GET /api/v1/webhooks/{webhookId}.
func (h *WebhookHandlers) get(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := webhookTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	hook, err := h.store.Webhook(r.Context(), owner, id)
	if err != nil {
		h.fail(w, r, "get webhook", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeWebhookInfo,
		WebhookResponse{SuccessBase: success(TypeWebhookInfo), Webhook: webhookWire(hook)})
}

// update serves PATCH /api/v1/webhooks/{webhookId}.
func (h *WebhookHandlers) update(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := webhookTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	body, apiErr := parseWebhookBody(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if coreJSONAbsent(body.Name) && coreJSONAbsent(body.URL) && coreJSONAbsent(body.Events) {
		apierr.WriteError(w, r, coreInvalidJSON("at least one of name, url and events is required"))
		return
	}
	var params db.UpdateWebhookParams
	if !coreJSONAbsent(body.Name) {
		params.SetName = true
		if params.Name, apiErr = parseWebhookName(body.Name, 0); apiErr != nil {
			apierr.WriteError(w, r, apiErr)
			return
		}
	}
	if !coreJSONAbsent(body.URL) {
		url, apiErr := h.parseURL(body.URL)
		if apiErr != nil {
			apierr.WriteError(w, r, apiErr)
			return
		}
		params.URL = &url
	}
	if !coreJSONAbsent(body.Events) {
		if params.Events, apiErr = parseWebhookEvents(body.Events); apiErr != nil {
			apierr.WriteError(w, r, apiErr)
			return
		}
	}
	hook, err := h.store.UpdateWebhook(r.Context(), owner, id, params)
	if err != nil {
		h.fail(w, r, "update webhook", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeWebhookUpdated,
		WebhookResponse{SuccessBase: success(TypeWebhookUpdated), Webhook: webhookWire(hook)})
}

// delete serves DELETE /api/v1/webhooks/{webhookId}.
func (h *WebhookHandlers) delete(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := webhookTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if err := h.store.DeleteWebhook(r.Context(), owner, id); err != nil {
		h.fail(w, r, "delete webhook", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeWebhookDeleted,
		WebhookDeleteResponse{SuccessBase: success(TypeWebhookDeleted), ID: id})
}

// rotate serves POST /api/v1/webhooks/{webhookId}/rotate.
func (h *WebhookHandlers) rotate(w http.ResponseWriter, r *http.Request) {
	owner, id, apiErr := webhookTarget(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	secret, err := webhooks.NewSecret()
	if err != nil {
		h.fail(w, r, "rotate webhook secret", err)
		return
	}
	hook, err := h.store.RotateWebhookSecret(r.Context(), owner, id, secret)
	if err != nil {
		h.fail(w, r, "rotate webhook secret", err)
		return
	}
	writeWebhookSecret(w, http.StatusOK, TypeWebhookSecretRotated, hook, secret)
}

// writeWebhookSecret writes a response that carries a signing secret, which
// nothing on the way may keep.
func writeWebhookSecret(w http.ResponseWriter, status int, typ string, hook db.Webhook, secret string) {
	w.Header().Set("Cache-Control", "no-store")
	apierr.Write(w, status, typ,
		WebhookSecretResponse{SuccessBase: success(typ), Webhook: webhookWire(hook), Secret: secret})
}

// webhookIDRE is the shape of a webhook id; anything else cannot exist.
var webhookIDRE = regexp.MustCompile(`^wh_[a-f0-9]{24}$`)

// webhookTarget reads the authenticated owner and the path id.
func webhookTarget(r *http.Request) (uuid.UUID, string, *apierr.Error) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		return uuid.Nil(), "", apiErr
	}
	id := r.PathValue(ParamWebhookID)
	if !webhookIDRE.MatchString(id) {
		return uuid.Nil(), "", coreNotFound()
	}
	return owner, id, nil
}

// webhookBody holds the members of a create or update body, undecoded so that
// absent and null differ.
type webhookBody struct {
	Name   jsontext.Value `json:"name,omitzero"`
	URL    jsontext.Value `json:"url,omitzero"`
	Events jsontext.Value `json:"events,omitzero"`
}

// parseWebhookBody reads the required JSON object body.
func parseWebhookBody(r *http.Request) (webhookBody, *apierr.Error) {
	var body webhookBody
	raw, present, apiErr := lifecycleReadBody(r)
	if apiErr != nil {
		return body, apiErr
	}
	if !present {
		return body, coreInvalidJSON("request body must be a JSON object")
	}
	if err := json.Unmarshal(raw, &body, json.RejectUnknownMembers(true)); err != nil {
		return body, coreInvalidJSON("request body is not valid JSON or has unknown members")
	}
	return body, nil
}

// parseWebhookName accepts null or a string of minLength to [maxWebhookName]
// characters.
func parseWebhookName(raw jsontext.Value, minLength int) (*string, *apierr.Error) {
	var name *string
	if err := json.Unmarshal(raw, &name); err != nil {
		return nil, coreInvalidName("name must be a string or null")
	}
	if name == nil {
		return nil, nil
	}
	if n := utf8.RuneCountInString(*name); n < minLength || n > maxWebhookName {
		return nil, coreInvalidName("name must be at most 100 characters, and not empty on create")
	}
	return name, nil
}

// parseURL checks the url member and returns its stored form.
func (h *WebhookHandlers) parseURL(raw jsontext.Value) (string, *apierr.Error) {
	var value string
	if !coreJSONString(raw) || json.Unmarshal(raw, &value) != nil {
		return "", webhookInvalidURL("url must be a string")
	}
	normalized, err := webhooks.NormalizeURL(value, h.allowPrivate)
	if err != nil {
		return "", webhookInvalidURL(err.Error())
	}
	return normalized, nil
}

// parseWebhookEvents accepts a non-empty array of distinct known event types.
func parseWebhookEvents(raw jsontext.Value) ([]string, *apierr.Error) {
	var events []string
	if err := json.Unmarshal(raw, &events); err != nil || len(events) == 0 {
		return nil, webhookInvalidEvents()
	}
	for i, event := range events {
		if !webhooks.ValidEventType(event) || slices.Contains(events[:i], event) {
			return nil, webhookInvalidEvents()
		}
	}
	return events, nil
}

func webhookInvalidURL(message string) *apierr.Error {
	return apierr.New(http.StatusBadRequest, apierr.CodeInvalidURL, message)
}

func webhookInvalidEvents() *apierr.Error {
	return apierr.New(http.StatusBadRequest, apierr.CodeInvalidEvents,
		"events must list one or more distinct webhook event types")
}

// fail writes the answer for a store error. A canceled request gets none.
func (h *WebhookHandlers) fail(w http.ResponseWriter, r *http.Request, operation string, err error) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	var apiErr *apierr.Error
	switch {
	case errors.Is(err, db.ErrNotFound):
		apiErr = coreNotFound()
	case errors.Is(err, db.ErrWebhookLimit):
		apiErr = apierr.New(http.StatusConflict, apierr.CodeLimitReached,
			"an account can register at most 10 webhooks")
	case errors.Is(err, db.ErrWebhookURLTaken):
		apiErr = apierr.New(http.StatusConflict, apierr.CodeConflict,
			"a webhook for this url already exists")
	default:
		h.logger.ErrorContext(ctx, "api: "+operation+" failed", "error", coreErrorName(err))
		apiErr = coreInternal()
	}
	apierr.WriteError(w, r, apiErr)
}
