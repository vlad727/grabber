package getdata

import (
	"golang.org/x/net/context"
	"grabber/pkg/common"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"log"
	"os"
	"time"
)

var (
	logger = log.New(os.Stdout, "", log.LstdFlags|log.Lshortfile)
	// INFO:
	// ERROR:

	// inside cluster client, creates the in-cluster config
	config, _ = rest.InClusterConfig()

	// creates the clientset
	clientset, _ = kubernetes.NewForConfig(config)
)

// GetClusterRole func get cluster roles and put it to slice
func GetClusterRole() ([]common.ClusterRole, error) {

	// logging
	logger.Println("INFO: GetClusterRole started")

	// list cluster role binding
	listClusterRoles, err := clientset.RbacV1().ClusterRoles().List(context.Background(), v1.ListOptions{})
	if err != nil {
		logger.Println("ERROR: Failed to get clusterrolebindings: %v", err)
		return nil, err
	}

	sliceClusterRoles := []common.ClusterRole{}
	// iterate over Item to get cluster role name and labels
	for _, rb := range listClusterRoles.Items {
		sliceClusterRoles = append(sliceClusterRoles, common.ClusterRole{
			Metadata: struct {
				Name   string            `json:"name"`
				Labels map[string]string `json:"labels"`
			}{
				Name:   rb.Name,
				Labels: rb.Labels,
			},
		})
	}

	logger.Printf("INFO: Cluster Role slice has %d elements", len(sliceClusterRoles))
	return sliceClusterRoles, nil

}

// GetCrbCr func get cluster role bindings and cluster role from API kubernets and return map with cluster role bindings and cluster role names
func GetCrbCr() (map[string]string, error) {

	// logging
	logger.Println("INFO: GetCrbCr started")

	// time execution start
	start := time.Now()

	// get all cluster role binding
	listCRB, err := clientset.RbacV1().ClusterRoleBindings().List(context.Background(), v1.ListOptions{})
	if err != nil {
		logger.Println("ERROR: Failed to get clusterrolebindings")
		return nil, err
	}

	// declare empty slice for cluster role bindings and cluster role names
	mapCrbNameCrbCR := make(map[string]string)

	// iterate over all cluster role bindings
	for _, crb := range listCRB.Items {
		mapCrbNameCrbCR[crb.Name] = crb.RoleRef.Name
	}

	// time execution end
	end := time.Since(start)
	logger.Printf("INFO: Time execution for GetData function: %s", end)

	return mapCrbNameCrbCR, nil

}

// GetSaNs func get service accounts from API kubernets and return map with service accounts and namespaces
func GetNsSa() ([]map[string]string, error) {

	// logging
	logger.Println("INFO: GetNsSa started")

	// get all service accounts and their namespaces
	// object with type *v1.ServiceAccountList which one contain list of service accounts
	listSa, err := clientset.CoreV1().ServiceAccounts("").List(context.Background(), v1.ListOptions{})
	if err != nil {
		logger.Printf("ERROR: Failed to get serviceaccounts: %v", err)
		return nil, err
	}

	// declare different types of data
	slMapNsSa := []map[string]string{} // [{"bridge-box-console": "console"}, {"bridge-box-console": "default"}, {"bridge-box-dex": "default"}, {"bridge-box-dex": "dex"},
	//mapNsSaSlice := make(map[string][]string) // [bridge-box-console: default, console] DEPRECATED because we do not need it for now

	// iterate over all service accounts object
	for _, item := range listSa.Items {
		// make new map every iteration
		mapNsSa := make(map[string]string)
		mapNsSa[item.Namespace] = item.Name
		slMapNsSa = append(slMapNsSa, mapNsSa)

		//mapNsSaSlice[item.Namespace] = append(mapNsSaSlice[item.Namespace], item.Name)

	}
	return slMapNsSa, nil

}

func GetRoleBinding() ([]common.RoleBindingStruct, error) {
	// Get list RoleBindings for all namespaces
	listRB, err := clientset.RbacV1().RoleBindings("").List(context.TODO(), v1.ListOptions{})
	if err != nil {
		logger.Printf("ERROR: Failed to get rolebindings. %s", err)
		logger.Println(err)
	}
	// empty slice!!! for RoleBindingStruct
	rbData := []common.RoleBindingStruct{}
	// iterate over *v1.RoleBindingList
	for _, rb := range listRB.Items {

		var subjects []common.Subjects // slice of structs with kind and name, role binding subject may contain more than one

		// iterate over subjects and collect all subjects to slice of structs
		for _, el := range rb.Subjects {
			subjects = append(subjects,
				common.Subjects{Kind: el.Kind, Name: el.Name},
			)
		}
		// append RoleBindingStruct to slice
		rbData = append(rbData, common.RoleBindingStruct{

			// fill fields for struct from element of *v1.RoleBindingList
			Metadata: common.Metadata{
				Name:      rb.Name,
				Namespace: rb.Namespace,
			},
			RoleRef: common.RoleRef{
				Kind: rb.RoleRef.Kind,
				Name: rb.RoleRef.Name,
			},
			Subjects: subjects,
		})

	}

	return rbData, nil
}
