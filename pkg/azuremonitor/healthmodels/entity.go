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
	EntityName  string             `json:"entityName"`
	Snapshot    json.RawMessage    `json:"snapshot,omitempty"`
	Transitions *[]json.RawMessage `json:"transitions,omitempty"`
	Error       string             `json:"error,omitempty"`
}

func readEntity(ctx context.Context, client *http.Client, endpoint *url.URL, name string, timeRange backend.TimeRange, history bool) entityResult {
	result := entityResult{EntityName: name}
	target := endpoint.JoinPath("api", "entities", name)
	params := url.Values{"api-version": {DataPlaneAPIVersion}}
	if history {
		target = target.JoinPath("transitions")
		params.Set("startAt", timeRange.From.UTC().Format(time.RFC3339Nano))
		params.Set("endAt", timeRange.To.UTC().Format(time.RFC3339Nano))
	} else {
		params.Set("timestamp", timeRange.To.UTC().Format(time.RFC3339Nano))
	}
	target.RawQuery = params.Encode()
	if err := fetchEntity(ctx, client, target, history, &result); err != nil {
		result.Error = err.Error()
		result.Snapshot, result.Transitions = nil, nil
	}
	return result
}

func fetchEntity(ctx context.Context, client *http.Client, target *url.URL, history bool, result *entityResult) error {
	if !history {
		if err := getJSON(ctx, client, target, &result.Snapshot); err != nil {
			return err
		}
		var snapshot struct {
			EntityName  string `json:"entityName"`
			HealthState string `json:"healthState"`
		}
		if err := json.Unmarshal(result.Snapshot, &snapshot); err != nil || snapshot.EntityName != result.EntityName || snapshot.HealthState == "" {
			return fmt.Errorf("the snapshot is missing its expected entityName or healthState")
		}
		return nil
	}
	transitions, err := getPages(ctx, client, target)
	if err != nil {
		return err
	}
	for _, raw := range transitions {
		var transition struct {
			PreviousState string    `json:"previousState"`
			NewState      string    `json:"newState"`
			OccurredAt    time.Time `json:"occurredAt"`
		}
		if err := json.Unmarshal(raw, &transition); err != nil || transition.PreviousState == "" || transition.NewState == "" || transition.OccurredAt.IsZero() {
			return fmt.Errorf("Health Models history contains a malformed transition")
		}
	}
	// Keep an empty history as an array, not an omitted field.
	if transitions == nil {
		transitions = []json.RawMessage{}
	}
	result.Transitions = &transitions
	return nil
}
