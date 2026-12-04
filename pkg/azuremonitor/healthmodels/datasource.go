package healthmodels

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/data"

	"github.com/grafana/grafana-azure-monitor-datasource/pkg/azuremonitor/kinds/dataquery"
	"github.com/grafana/grafana-azure-monitor-datasource/pkg/azuremonitor/types"
)

const maxConcurrentReads = 10

var modelIDPattern = regexp.MustCompile(`(?i)^/subscriptions/[^/%?#]+/resourcegroups/[^/%?#]+/providers/microsoft\.cloudhealth/healthmodels/[^/%?#]+$`)
var entityNamePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9-]{1,258}[a-zA-Z0-9]$`)

type Datasource struct{}

func (d *Datasource) ResourceRequest(rw http.ResponseWriter, _ *http.Request, _ *http.Client) (http.ResponseWriter, error) {
	return rw, fmt.Errorf("Health Models data is only available through query execution")
}

func (d *Datasource) ExecuteTimeSeriesQuery(ctx context.Context, queries []backend.DataQuery, info types.DatasourceInfo, client *http.Client, audience string, _ bool) (*backend.QueryDataResponse, error) {
	response := backend.NewQueryDataResponse()
	for _, query := range queries {
		result, err := executeQuery(ctx, query, info, client, audience)
		if err != nil {
			if !backend.IsPluginError(err) {
				err = backend.DownstreamError(err)
			}
			result = backend.ErrorResponseWithErrorSource(err)
		}
		response.Responses[query.RefID] = result
	}
	return response, nil
}

func executeQuery(ctx context.Context, query backend.DataQuery, info types.DatasourceInfo, client *http.Client, audience string) (backend.DataResponse, error) {
	var model dataquery.AzureMonitorQuery
	if err := json.Unmarshal(query.JSON, &model); err != nil {
		return backend.DataResponse{}, backend.PluginError(fmt.Errorf("decode Health Models query: %w", err))
	}
	healthQuery := model.AzureHealthModels
	if healthQuery == nil || healthQuery.HealthModelResourceId == nil || healthQuery.QueryType == nil {
		return backend.DataResponse{}, fmt.Errorf("select a Health Model and query type")
	}
	modelID := *healthQuery.HealthModelResourceId
	if !modelIDPattern.MatchString(modelID) {
		return backend.DataResponse{}, fmt.Errorf("healthModelResourceId must be a full Health Model ARM resource ID")
	}
	for _, part := range strings.Split(modelID, "/") {
		if part == "." || part == ".." {
			return backend.DataResponse{}, fmt.Errorf("Health Model resource ID must not contain relative path segments")
		}
	}
	if model.Subscription != nil && *model.Subscription != "" && !strings.EqualFold(*model.Subscription, strings.Split(modelID, "/")[2]) {
		return backend.DataResponse{}, fmt.Errorf("the selected Health Model does not belong to the selected subscription")
	}
	history := *healthQuery.QueryType == dataquery.AzureHealthModelsQueryTypeEntityHealthHistory
	if !history && *healthQuery.QueryType != dataquery.AzureHealthModelsQueryTypeEntityHealthSnapshot {
		return backend.DataResponse{}, fmt.Errorf("unsupported Health Models query type: %s", *healthQuery.QueryType)
	}
	if query.TimeRange.To.IsZero() || (history && (query.TimeRange.From.IsZero() || !query.TimeRange.From.Before(query.TimeRange.To))) {
		return backend.DataResponse{}, fmt.Errorf("Health Models requires a valid query time range")
	}
	arm, ok := info.Services[types.RouteAzureMonitor]
	if !ok || arm.HTTPClient == nil || client == nil {
		return backend.DataResponse{}, fmt.Errorf("Health Models requires configured ARM and Cloud Health clients")
	}
	armClient, healthClient := *arm.HTTPClient, *client
	armClient.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	healthClient.CheckRedirect = armClient.CheckRedirect
	params := url.Values{"api-version": {ARMApiVersion}, "timestamp": {query.TimeRange.To.UTC().Format(time.RFC3339Nano)}}
	modelURL, err := requestURL(arm.URL, modelID, params)
	if err != nil {
		return backend.DataResponse{}, err
	}
	var metadata healthModel
	if err := getJSON(ctx, &armClient, modelURL, &metadata); err != nil {
		return backend.DataResponse{}, err
	}
	if !strings.EqualFold(metadata.ID, modelID) || metadata.Name == "" {
		return backend.DataResponse{}, fmt.Errorf("Health Model metadata is missing its expected id or name")
	}
	endpoint, err := ValidateEndpoint(metadata.Properties.DataPlaneURI, audience)
	if err != nil {
		return backend.DataResponse{}, fmt.Errorf("invalid ARM properties.dataPlaneUri: %w", err)
	}
	entityURL := modelURL.JoinPath("entities")
	entityURL.RawQuery = modelURL.RawQuery
	entityRecords, err := getPages(ctx, &armClient, entityURL)
	if err != nil {
		return backend.DataResponse{}, err
	}
	entities := make([]entityDefinition, len(entityRecords))
	names := make([]string, len(entities))
	seen := make(map[string]bool)
	for i, raw := range entityRecords {
		entity := &entities[i]
		if err := json.Unmarshal(raw, entity); err != nil {
			return backend.DataResponse{}, backend.PluginError(fmt.Errorf("decode Health Models entity: %w", err))
		}
		if entity.ID == "" || !entityNamePattern.MatchString(entity.Name) || entity.Properties == nil || seen[entity.Name] {
			return backend.DataResponse{}, fmt.Errorf("the entity list contains a malformed or duplicate entity")
		}
		names[i], seen[entity.Name] = entity.Name, true
	}
	relationshipURL := modelURL.JoinPath("relationships")
	relationshipURL.RawQuery = modelURL.RawQuery
	relationshipRecords, err := getPages(ctx, &armClient, relationshipURL)
	if err != nil {
		return backend.DataResponse{}, err
	}
	relationships := make([]relationshipDefinition, len(relationshipRecords))
	for i, raw := range relationshipRecords {
		relationship := &relationships[i]
		if err := json.Unmarshal(raw, relationship); err != nil {
			return backend.DataResponse{}, backend.PluginError(fmt.Errorf("decode Health Models relationship: %w", err))
		}
		if relationship.ID == "" || relationship.Name == "" || relationship.Properties.ParentEntityName == "" || relationship.Properties.ChildEntityName == "" {
			return backend.DataResponse{}, fmt.Errorf("the relationship list contains a malformed relationship")
		}
	}
	results := make([]entityResult, len(names))
	for offset := 0; offset < len(names); offset += maxConcurrentReads {
		if err := ctx.Err(); err != nil {
			return backend.DataResponse{}, err
		}
		var group sync.WaitGroup
		for i := offset; i < min(offset+maxConcurrentReads, len(names)); i++ {
			group.Go(func() {
				results[i] = readEntity(ctx, &healthClient, endpoint, names[i], query.TimeRange, history)
			})
		}
		group.Wait()
	}
	if err := ctx.Err(); err != nil {
		return backend.DataResponse{}, err
	}
	resultFrame := responseFrame(query, entities, results, history)
	failed, firstFailure := 0, ""
	errorSource := backend.ErrorSourceDownstream
	for _, result := range results {
		if result.Error != "" {
			failed++
			if result.ErrorSource == backend.ErrorSourcePlugin {
				errorSource = backend.ErrorSourcePlugin
			}
			if firstFailure == "" {
				firstFailure = fmt.Sprintf("%s: %s", result.EntityName, result.Error)
			}
		}
	}
	response := backend.DataResponse{}
	if failed > 0 {
		resultFrame.AppendNotices(data.Notice{Severity: data.NoticeSeverityWarning,
			Text: fmt.Sprintf("%d of %d Health Model entity reads failed; see each entity's error field", failed, len(results))})
		if failed == len(results) {
			response = backend.ErrorResponseWithErrorSource(backend.NewErrorWithSource(
				fmt.Errorf("all %d Health Model entity reads failed; first failure for %s", failed, firstFailure), errorSource))
		}
	}
	response.Frames = data.Frames{resultFrame, relationshipsFrame(query.RefID, relationships)}
	return response, nil
}
