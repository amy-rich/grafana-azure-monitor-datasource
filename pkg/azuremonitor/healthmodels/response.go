package healthmodels

import (
	"sort"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/data"
)

type healthModel struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	Properties struct {
		DataPlaneURI string `json:"dataPlaneUri"`
	} `json:"properties"`
}

type entityDefinition struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	Properties *struct {
		DisplayName string `json:"displayName"`
	} `json:"properties"`
}

type relationshipDefinition struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	Properties struct {
		ParentEntityName string `json:"parentEntityName"`
		ChildEntityName  string `json:"childEntityName"`
	} `json:"properties"`
}

func relationshipsFrame(refID string, relationships []relationshipDefinition) *data.Frame {
	frame := data.NewFrame("relationships",
		data.NewField("relationshipId", nil, []string{}),
		data.NewField("relationshipName", nil, []string{}),
		data.NewField("parentEntityName", nil, []string{}),
		data.NewField("childEntityName", nil, []string{}))
	frame.RefID = refID
	frame.Meta = &data.FrameMeta{PreferredVisualization: data.VisTypeTable}
	for _, relationship := range relationships {
		frame.AppendRow(relationship.ID, relationship.Name, relationship.Properties.ParentEntityName, relationship.Properties.ChildEntityName)
	}
	return frame
}

func responseFrame(query backend.DataQuery, entities []entityDefinition, results []entityResult, history bool) *data.Frame {
	var resultFrame *data.Frame
	if history {
		resultFrame = historyFrame(entities, results)
	} else {
		resultFrame = snapshotFrame(entities, results, query.TimeRange.To)
	}
	resultFrame.RefID = query.RefID
	resultFrame.Meta = &data.FrameMeta{PreferredVisualization: data.VisTypeTable}
	return resultFrame
}

func snapshotFrame(entities []entityDefinition, results []entityResult, timestamp time.Time) *data.Frame {
	frame := data.NewFrame("snapshots",
		data.NewField("timestamp", nil, []time.Time{}),
		data.NewField("entityId", nil, []string{}),
		data.NewField("entityName", nil, []string{}),
		data.NewField("displayName", nil, []string{}),
		data.NewField("healthState", nil, []*string{}),
		data.NewField("error", nil, []string{}))
	for i, result := range results {
		var state *string
		if result.Error == "" {
			state = &result.Snapshot.HealthState
		}
		frame.AppendRow(timestamp.UTC(), entities[i].ID, result.EntityName, entities[i].Properties.DisplayName, state, result.Error)
	}
	return frame
}

func historyFrame(entities []entityDefinition, results []entityResult) *data.Frame {
	type row struct {
		timestamp     *time.Time
		entity        entityDefinition
		previousState *string
		newState      *string
		err           string
	}
	var rows []row
	for i, result := range results {
		if result.Error != "" {
			rows = append(rows, row{entity: entities[i], err: result.Error})
			continue
		}
		for _, transition := range result.Transitions {
			timestamp := transition.OccurredAt.UTC()
			rows = append(rows, row{timestamp: &timestamp, entity: entities[i], previousState: &transition.PreviousState, newState: &transition.NewState})
		}
	}
	// Failed reads have no event timestamp and sort after real transitions.
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].timestamp == nil {
			return false
		}
		return rows[j].timestamp == nil || rows[i].timestamp.Before(*rows[j].timestamp)
	})
	frame := data.NewFrame("transitions",
		data.NewField("occurredAt", nil, []*time.Time{}),
		data.NewField("entityId", nil, []string{}),
		data.NewField("entityName", nil, []string{}),
		data.NewField("displayName", nil, []string{}),
		data.NewField("previousState", nil, []*string{}),
		data.NewField("newState", nil, []*string{}),
		data.NewField("error", nil, []string{}))
	for _, row := range rows {
		frame.AppendRow(row.timestamp, row.entity.ID, row.entity.Name, row.entity.Properties.DisplayName, row.previousState, row.newState, row.err)
	}
	return frame
}
