package common

import "time"

var (
	Dbname       = "k8s-data" // db name
	CollectNsSa  = "nssa"     // collection for namespaces and their service accounts
	CollectCr    = "cr"       // collection for clusterroles
	CollectCrbCr = "crbcr"    // collection for map clusterrolebindings and clusterroles
	CollectRb    = "rb"       // collection for RoleBindings
)

// struct for cluster role
type ClusterRole struct {
	Metadata struct {
		Name   string            `json:"name"`
		Labels map[string]string `json:"labels"`
	} `json:"metadata"`
}

// struct for clusterrolebinding
type ClusterRoleBinding struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		CreationTimestamp time.Time `json:"creationTimestamp"`
		Name              string    `json:"name"`
		ResourceVersion   string    `json:"resourceVersion"`
		UID               string    `json:"uid"`
	} `json:"metadata"`
	RoleRef struct {
		APIGroup string `json:"apiGroup"`
		Kind     string `json:"kind"`
		Name     string `json:"name"`
	} `json:"roleRef"`
	Subjects []struct {
		Kind      string `json:"kind"`
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"subjects"`
}

// struct for RoleBindings
type RoleBindingStruct struct {
	Kind     string     `json:"kind"`
	Metadata Metadata   `json:"metadata"`
	RoleRef  RoleRef    `json:"roleRef"`
	Subjects []Subjects `json:"subjects"`
}
type Metadata struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
}
type RoleRef struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}
type Subjects struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// This struct for rabbitmq messages
type ServiceAccounts struct {
	Kind                    string
	ServiceaccountNamespace string
	Serviceaccount          string
	Operation               string
}
