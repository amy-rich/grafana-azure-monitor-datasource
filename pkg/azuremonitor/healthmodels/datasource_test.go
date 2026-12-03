package healthmodels

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/stretchr/testify/require"

	"github.com/grafana/grafana-azure-monitor-datasource/pkg/azuremonitor/types"
)

const testModelID = "/subscriptions/sub-a/resourceGroups/rg/providers/Microsoft.CloudHealth/healthmodels/model-1"

func testQuery(history bool) backend.DataQuery {
	queryType := "Entity Health Snapshot"
	if history {
		queryType = "Entity Health History"
	}
	return backend.DataQuery{RefID: "A", QueryType: types.RouteAzureHealthModels,
		JSON:      json.RawMessage(fmt.Sprintf(`{"subscription":"sub-a","azureHealthModels":{"healthModelResourceId":%q,"queryType":%q}}`, testModelID, queryType)),
		TimeRange: backend.TimeRange{From: time.Date(2026, 11, 24, 22, 0, 0, 0, time.UTC), To: time.Date(2026, 11, 24, 23, 0, 0, 0, time.UTC)}}
}

func armResponse(req *http.Request) (*http.Response, error) {
	switch req.URL.Path {
	case testModelID:
		return jsonResponse(200, fmt.Sprintf(`{"id":%q,"name":"model-1","location":"uksouth","tags":{"keep":"yes"},"properties":{"dataPlaneUri":%q}}`, testModelID, testEndpoint)), nil
	case testModelID + "/entities":
		return jsonResponse(200, `{"value":[{"id":"child-id","name":"child-entity","properties":{"displayName":"Child"}}]}`), nil
	case testModelID + "/relationships":
		return jsonResponse(200, `{"value":[]}`), nil
	default:
		return nil, fmt.Errorf("unexpected ARM operation: %s", req.URL)
	}
}

func testServices(arm, health roundTripFunc) (types.DatasourceInfo, *http.Client) {
	return types.DatasourceInfo{Services: map[string]types.DatasourceService{
		types.RouteAzureMonitor: {URL: "https://management.azure.com", HTTPClient: &http.Client{Transport: arm}},
	}}, &http.Client{Transport: health}
}

func frameRecord(t *testing.T, frame *data.Frame, index int) map[string]any {
	t.Helper()
	body, err := json.Marshal(frame.Fields[0].At(index))
	require.NoError(t, err)
	var record map[string]any
	require.NoError(t, json.Unmarshal(body, &record))
	return record
}

func TestBackendQueryResolvesEndpointAndBuildsFrames(t *testing.T) {
	for _, history := range []bool{false, true} {
		for _, fromAlert := range []bool{false, true} {
			t.Run(fmt.Sprintf("history=%t/fromAlert=%t", history, fromAlert), func(t *testing.T) {
				armCalls := 0
				var entityRequest *http.Request
				info, client := testServices(func(req *http.Request) (*http.Response, error) {
					armCalls++
					require.Equal(t, "management.azure.com", req.URL.Host)
					require.Equal(t, ARMApiVersion, req.URL.Query().Get("api-version"))
					require.Equal(t, "2026-11-24T23:00:00Z", req.URL.Query().Get("timestamp"))
					return armResponse(req)
				}, func(req *http.Request) (*http.Response, error) {
					entityRequest = req
					if history {
						return jsonResponse(200, `{"value":[{"previousState":"Unknown","newState":"Healthy","occurredAt":"2026-11-23T00:00:00Z","reason":"keep"}]}`), nil
					}
					return jsonResponse(200, `{"entityName":"child-entity","healthState":"Healthy","signalInputs":[]}`), nil
				})
				response, err := (&Datasource{}).ExecuteTimeSeriesQuery(context.Background(), []backend.DataQuery{testQuery(history)}, info, client, testAudience, fromAlert)
				require.NoError(t, err)
				result := response.Responses["A"]
				require.NoError(t, result.Error)
				require.Len(t, result.Frames, 4)
				require.Equal(t, 3, armCalls)
				for i, name := range []string{"healthModel", "entities", "relationships"} {
					require.Equal(t, name, result.Frames[i].Name)
					require.Equal(t, "A", result.Frames[i].RefID)
					require.Equal(t, data.FieldTypeNullableJSON, result.Frames[i].Fields[0].Type())
				}
				require.Equal(t, map[string]any{"keep": "yes"}, frameRecord(t, result.Frames[0], 0)["tags"])
				require.Equal(t, "model-1.data.cloudhealth.azure.com", entityRequest.URL.Host)
				require.Equal(t, DataPlaneAPIVersion, entityRequest.URL.Query().Get("api-version"))
				require.Equal(t, "application/json", entityRequest.Header.Get("Accept"))
				require.Nil(t, client.CheckRedirect)
				require.Nil(t, info.Services[types.RouteAzureMonitor].HTTPClient.CheckRedirect)
				record := frameRecord(t, result.Frames[3], 0)
				if history {
					require.Equal(t, "transitions", result.Frames[3].Name)
					require.Equal(t, "2026-11-24T22:00:00Z", entityRequest.URL.Query().Get("startAt"))
					require.Equal(t, "2026-11-24T23:00:00Z", entityRequest.URL.Query().Get("endAt"))
					require.Contains(t, fmt.Sprint(record["transitions"]), "2026-11-23")
				} else {
					require.Equal(t, "snapshots", result.Frames[3].Name)
					require.Equal(t, "Healthy", record["snapshot"].(map[string]any)["healthState"])
				}
			})
		}
	}
}

func TestBackendQueryIgnoresLegacyBrowserEndpoint(t *testing.T) {
	info, client := testServices(armResponse, func(req *http.Request) (*http.Response, error) {
		if req.URL.Host != "model-1.data.cloudhealth.azure.com" {
			return nil, fmt.Errorf("used browser-supplied endpoint")
		}
		return jsonResponse(200, `{"entityName":"child-entity","healthState":"Healthy"}`), nil
	})
	query := testQuery(false)
	query.JSON = json.RawMessage(strings.Replace(string(query.JSON), `"queryType":`, `"dataplaneUrl":"https://attacker.test","queryType":`, 1))
	response, err := (&Datasource{}).ExecuteTimeSeriesQuery(context.Background(), []backend.DataQuery{query}, info, client, testAudience, false)
	require.NoError(t, err)
	require.NoError(t, response.Responses["A"].Error)
}

func TestBackendQueryKeepsPartialAndAllEntityFailures(t *testing.T) {
	for _, all := range []bool{false, true} {
		t.Run(fmt.Sprint(all), func(t *testing.T) {
			info, client := testServices(func(req *http.Request) (*http.Response, error) {
				if strings.HasSuffix(req.URL.Path, "/entities") {
					return jsonResponse(200, `{"value":[{"id":"a","name":"healthy-entity","properties":{}},{"id":"b","name":"failed-entity","properties":{}}]}`), nil
				}
				return armResponse(req)
			}, func(req *http.Request) (*http.Response, error) {
				if all || strings.HasSuffix(req.URL.Path, "failed-entity") {
					return jsonResponse(403, `{"error":{"code":"Forbidden","message":"Health read denied"}}`), nil
				}
				return jsonResponse(200, `{"entityName":"healthy-entity","healthState":"Healthy"}`), nil
			})
			response, err := (&Datasource{}).ExecuteTimeSeriesQuery(context.Background(), []backend.DataQuery{testQuery(false)}, info, client, testAudience, false)
			require.NoError(t, err)
			result := response.Responses["A"]
			require.Len(t, result.Frames, 4)
			require.Contains(t, frameRecord(t, result.Frames[3], 1)["error"], "Health read denied")
			require.Len(t, result.Frames[3].Meta.Notices, 1)
			if all {
				require.ErrorContains(t, result.Error, "all 2")
				require.Equal(t, backend.ErrorSourceDownstream, result.ErrorSource)
			} else {
				require.NoError(t, result.Error)
			}
		})
	}
}

func TestBackendQueryReportsARMErrorsAndUnsafeEndpoints(t *testing.T) {
	for _, mode := range []string{"ARM error", "missing URL", "unsafe URL", "wrong model", "duplicate entity", "malformed relationship"} {
		t.Run(mode, func(t *testing.T) {
			var healthCalls atomic.Int32
			info, client := testServices(func(req *http.Request) (*http.Response, error) {
				switch {
				case mode == "ARM error":
					return jsonResponse(400, `{"error":{"code":"NoRegisteredProviderFound","message":"API version unavailable"}}`), nil
				case mode == "duplicate entity" && strings.HasSuffix(req.URL.Path, "/entities"):
					return jsonResponse(200, `{"value":[{"id":"a","name":"child-entity","properties":{}},{"id":"b","name":"child-entity","properties":{}}]}`), nil
				case mode == "malformed relationship" && strings.HasSuffix(req.URL.Path, "/relationships"):
					return jsonResponse(200, `{"value":[{"id":"a","name":"link","properties":{}}]}`), nil
				case req.URL.Path == testModelID && (mode == "missing URL" || mode == "unsafe URL" || mode == "wrong model"):
					id, endpoint := testModelID, ""
					if mode == "unsafe URL" {
						endpoint = "https://attacker.test"
					} else if mode == "wrong model" {
						id, endpoint = testModelID+"-other", testEndpoint
					}
					return jsonResponse(200, fmt.Sprintf(`{"id":%q,"name":"model-1","properties":{"dataPlaneUri":%q}}`, id, endpoint)), nil
				}
				return armResponse(req)
			}, func(req *http.Request) (*http.Response, error) {
				healthCalls.Add(1)
				return nil, fmt.Errorf("unexpected health request")
			})
			response, err := (&Datasource{}).ExecuteTimeSeriesQuery(context.Background(), []backend.DataQuery{testQuery(false)}, info, client, testAudience, false)
			require.NoError(t, err)
			result := response.Responses["A"]
			require.Error(t, result.Error)
			require.Empty(t, result.Frames)
			require.Zero(t, healthCalls.Load())
			if mode == "ARM error" {
				require.ErrorContains(t, result.Error, "API version unavailable")
			}
		})
	}
}

func TestBackendQueryCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	info, client := testServices(armResponse, func(req *http.Request) (*http.Response, error) {
		cancel()
		return nil, req.Context().Err()
	})
	response, err := (&Datasource{}).ExecuteTimeSeriesQuery(ctx, []backend.DataQuery{testQuery(false)}, info, client, testAudience, false)
	require.NoError(t, err)
	require.ErrorIs(t, response.Responses["A"].Error, context.Canceled)
	require.Empty(t, response.Responses["A"].Frames)
}

func TestBackendQueryEmptyHistoryAndMalformedHealth(t *testing.T) {
	for _, mode := range []string{"empty", "snapshot", "history"} {
		t.Run(mode, func(t *testing.T) {
			info, client := testServices(armResponse, func(req *http.Request) (*http.Response, error) {
				body := `{"value":[]}`
				if mode == "snapshot" {
					body = `{"entityName":"wrong-entity","healthState":"Healthy"}`
				} else if mode == "history" {
					body = `{"value":[{"previousState":"Unknown","newState":"Healthy","occurredAt":"invalid"}]}`
				}
				return jsonResponse(200, body), nil
			})
			response, err := (&Datasource{}).ExecuteTimeSeriesQuery(context.Background(), []backend.DataQuery{testQuery(mode != "snapshot")}, info, client, testAudience, false)
			require.NoError(t, err)
			if mode == "empty" {
				require.NoError(t, response.Responses["A"].Error)
				require.Equal(t, []any{}, frameRecord(t, response.Responses["A"].Frames[3], 0)["transitions"])
			} else {
				require.Error(t, response.Responses["A"].Error)
			}
		})
	}
}

func TestBackendQueryRejectsInvalidQueriesBeforeARMReads(t *testing.T) {
	for _, mode := range []string{"missing model", "relative path", "wrong subscription", "unknown type", "invalid range"} {
		t.Run(mode, func(t *testing.T) {
			query := testQuery(true)
			switch mode {
			case "missing model":
				query.JSON = json.RawMessage(`{"azureHealthModels":{}}`)
			case "relative path":
				query.JSON = json.RawMessage(strings.Replace(string(query.JSON), "model-1", "..", 1))
			case "wrong subscription":
				query.JSON = json.RawMessage(strings.Replace(string(query.JSON), `"subscription":"sub-a"`, `"subscription":"sub-b"`, 1))
			case "unknown type":
				query.JSON = json.RawMessage(strings.Replace(string(query.JSON), "Entity Health History", "invalid", 1))
			case "invalid range":
				query.TimeRange.From = query.TimeRange.To
			}
			calls := 0
			info, client := testServices(func(req *http.Request) (*http.Response, error) {
				calls++
				return armResponse(req)
			}, nil)
			response, err := (&Datasource{}).ExecuteTimeSeriesQuery(context.Background(), []backend.DataQuery{query}, info, client, testAudience, false)
			require.NoError(t, err)
			require.Error(t, response.Responses["A"].Error)
			require.Zero(t, calls)
		})
	}
}

func TestBackendQueryDoesNotFollowRedirects(t *testing.T) {
	calls := 0
	info, client := testServices(func(req *http.Request) (*http.Response, error) {
		calls++
		response := jsonResponse(http.StatusFound, `{"error":{"message":"Redirect not allowed"}}`)
		response.Header.Set("Location", "https://attacker.test")
		return response, nil
	}, nil)
	response, err := (&Datasource{}).ExecuteTimeSeriesQuery(context.Background(), []backend.DataQuery{testQuery(false)}, info, client, testAudience, false)
	require.NoError(t, err)
	require.ErrorContains(t, response.Responses["A"].Error, "Redirect not allowed")
	require.Equal(t, 1, calls)
	require.Nil(t, info.Services[types.RouteAzureMonitor].HTTPClient.CheckRedirect)
}
