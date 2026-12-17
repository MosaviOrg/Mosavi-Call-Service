package infra

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
)

// InstanceID returns a stable identifier for this instance: the ECS task ID when the ECS metadata endpoint is
// available, otherwise HOSTNAME, otherwise a random UUID. It is used as the svcstream consumer name.
func InstanceID() string {
	metaURI := os.Getenv("ECS_CONTAINER_METADATA_URI_V4")
	if metaURI != "" {
		taskArn, err := fetchTaskARN(metaURI + "/task")
		if err == nil && taskArn != "" {
			if idx := strings.LastIndex(taskArn, "/"); idx >= 0 && idx+1 < len(taskArn) {
				return taskArn[idx+1:]
			}
			return taskArn
		}
	}
	if hn := strings.TrimSpace(os.Getenv("HOSTNAME")); hn != "" {
		return hn
	}
	return uuid.NewString()
}

type ecsTaskMeta struct {
	TaskARN string `json:"TaskARN"`
}

func fetchTaskARN(url string) (string, error) {
	client := &http.Client{
		Timeout: 1200 * time.Millisecond,
		Transport: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   800 * time.Millisecond,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			TLSHandshakeTimeout:   800 * time.Millisecond,
			ResponseHeaderTimeout: 800 * time.Millisecond,
		},
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		return "", err
	}
	var meta ecsTaskMeta
	if err := json.Unmarshal(body, &meta); err != nil {
		return "", err
	}
	return strings.TrimSpace(meta.TaskARN), nil
}
