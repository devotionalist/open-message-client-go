package om

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// adminBaseURL resolves Config.AdminURL or derives http://host:8080 from ServiceURL.
func (c *Client) adminBaseURL() (string, error) {
	if u := strings.TrimSpace(c.cfg.AdminURL); u != "" {
		return strings.TrimRight(u, "/"), nil
	}
	host := dialAddr(c.cfg.ServiceURL)
	if host == "" {
		return "", fmt.Errorf("AdminURL required (or ServiceURL to derive :8080)")
	}
	if i := strings.LastIndex(host, ":"); i > 0 {
		return "http://" + host[:i] + ":8080", nil
	}
	return "http://" + host + ":8080", nil
}

// GetNumPartitions reads Admin GET .../topics/{topic}/partitions.
//
// Steps: resolve Admin base → GET with Bearer → parse {"partitions":N}.
// Missing meta is reported as 1 (default single physical shard).
func (c *Client) GetNumPartitions(ctx context.Context, topic string) (int, error) {
	base, err := c.adminBaseURL()
	if err != nil {
		return 0, err
	}
	url := fmt.Sprintf("%s/admin/v1/topics/%s/partitions", base, topic)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	if c.cfg.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.AuthToken)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("get partitions: HTTP %d: %s", resp.StatusCode, string(body))
	}
	var out struct {
		Partitions int `json:"partitions"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return 0, err
	}
	if out.Partitions <= 0 {
		return 1, nil
	}
	return out.Partitions, nil
}

// topicShards maps a logical topic + partition count to physical topic names.
// Always `{logical}-partition-{i}` for i in [0,n); n is clamped to ≥1.
func topicShards(logical string, n int) []string {
	if n <= 0 {
		n = 1
	}
	out := make([]string, n)
	for i := 0; i < n; i++ {
		out[i] = partitionTopic(logical, i)
	}
	return out
}
