package healthmodels

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
)

type entityResult struct {
	EntityName  string
	Snapshot    entitySnapshot
	Transitions []entityTransition
	Error       string
	ErrorSource backend.ErrorSource
}

type entitySnapshot struct {
	EntityName  string `json:"entityName"`
	HealthState string `json:"healthState"`
}

type entityTransition struct {
	PreviousState string    `json:"previousState"`
	NewState      string    `json:"newState"`
	OccurredAt    time.Time `json:"occurredAt"`
}

func readEntity(ctx context.Context, client *http.Client, endpoint *url.URL, name string, timeRange backend.TimeRange, history bool) entityResult {
	result := entityResult{EntityName: name}
	path := "/api/entities/" + name
	params := url.Values{"api-version": {DataPlaneAPIVersion}}
	if history {
		path += "/transitions"
		params.Set("startAt", timeRange.From.UTC().Format(time.RFC3339Nano))
		params.Set("endAt", timeRange.To.UTC().Format(time.RFC3339Nano))
	} else {
		params.Set("timestamp", timeRange.To.UTC().Format(time.RFC3339Nano))
	}
	target, err := requestURL(endpoint.String(), path, params)
	if err != nil {
		result.Error = err.Error()
		return result
	}
	if err := fetchEntity(ctx, client, target, history, &result); err != nil {
		result.Error = err.Error()
		result.ErrorSource = backend.ErrorResponseWithErrorSource(err).ErrorSource
		result.Snapshot, result.Transitions = entitySnapshot{}, nil
	}
	return result
}

func fetchEntity(ctx context.Context, client *http.Client, target *url.URL, history bool, result *entityResult) error {
	if !history {
		if err := getJSON(ctx, client, target, &result.Snapshot); err != nil {
			return err
		}
		if result.Snapshot.EntityName != result.EntityName || result.Snapshot.HealthState == "" {
			return fmt.Errorf("the snapshot is missing its expected entityName or healthState")
		}
		return nil
	}
	transitions, err := getPages(ctx, client, target)
	if err != nil {
		return err
	}
	for _, raw := range transitions {
		var transition entityTransition
		if err := json.Unmarshal(raw, &transition); err != nil {
			return backend.PluginError(fmt.Errorf("decode Health Models transition: %w", err))
		}
		if transition.PreviousState == "" || transition.NewState == "" || transition.OccurredAt.IsZero() {
			return fmt.Errorf("Health Models history contains a malformed transition")
		}
		result.Transitions = append(result.Transitions, transition)
	}
	return nil
}
