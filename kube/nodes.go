package kube

import (
	"context"
	"strings"
)

// Node is one machine of the cluster as the worker reads it: its name and the images its kubelet reports.
type Node struct {
	Name   string
	Images map[string]bool
}

// HasImage says whether the node's kubelet reports image (a name such as "ghcr.io/…@sha256:…") among its images.
func (n Node) HasImage(image string) bool {
	return n.Images[image]
}

// HasDigest says whether the node's kubelet reports, under any name, the digest that image ("…@sha256:…") carries.
// The kubelet lists at most five names per image, so a digest that many repositories share can be listed without
// the name just pulled (titan-ops features/ovc-function/design.md#runtimes).
func (n Node) HasDigest(image string) bool {
	at := strings.LastIndex(image, "@sha256:")
	if at < 0 {
		return false
	}
	digest := image[at:]
	for name := range n.Images {
		if strings.HasSuffix(name, digest) {
			return true
		}
	}
	return false
}

type nodeList struct {
	Items []struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
		Status struct {
			Conditions []struct {
				Type   string `json:"type"`
				Status string `json:"status"`
			} `json:"conditions"`
			Images []struct {
				Names []string `json:"names"`
			} `json:"images"`
		} `json:"status"`
	} `json:"items"`
}

// ReadyNodes: every node whose Ready condition is True, with the images its kubelet reports in node.status.images.
// The kubelet reports at most --node-status-max-images images (50 by default), the largest first
// (titan-ops features/ovc-function/design.md#runtimes).
func (c *Client) ReadyNodes(ctx context.Context) ([]Node, error) {
	var list nodeList
	if err := c.GetJSON(ctx, "/api/v1/nodes", &list); err != nil {
		return nil, err
	}
	nodes := []Node{}
	for _, item := range list.Items {
		ready := false
		for _, condition := range item.Status.Conditions {
			if condition.Type == "Ready" && condition.Status == "True" {
				ready = true
			}
		}
		if !ready {
			continue
		}
		node := Node{Name: item.Metadata.Name, Images: map[string]bool{}}
		for _, image := range item.Status.Images {
			for _, name := range image.Names {
				node.Images[name] = true
			}
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}
