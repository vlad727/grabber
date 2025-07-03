package parserrouter

import (
	"fmt"
	"grabber/pkg/common"
	"grabber/pkg/rabbitmq/producer"
	"k8s.io/api/admission/v1beta1"
	"k8s.io/apimachinery/pkg/util/json"
	"log"
	"os"
	"reflect"
)

var (
	logger = log.New(os.Stdout, "", log.LstdFlags|log.Lshortfile)
)

type DataStruct struct {
	Kind                    string            `json:"kind"`
	ServiceaccountNamespace string            `json:"serviceAccountNamespace"`
	Serviceaccount          string            `json:"serviceAccount"`
	Operation               string            `json:"operation"`
	Namespace               string            `json:"namespace"`
	ClusterRole             string            `json:"clusterRole"`
	Labels                  map[string]string `json:"labels"`
	ClusterRoleBinding      string            `json:"clusterRoleBinding"`
	RoleBindingData         interface{}       `json:"roleBindingData"`
}

// Функция сравнения двух структур
func compareSubjects(oldSubjects []common.Subjects, newSubjects []common.Subjects) bool {
	if len(oldSubjects) != len(newSubjects) {
		return true
	}
	for i := range oldSubjects {
		if !reflect.DeepEqual(oldSubjects[i], newSubjects[i]) {
			return true
		}
	}
	return false
}

func ResourceParser(resource v1beta1.AdmissionReview) error {

	operation := string(resource.Request.Operation) // type of operation CREATE, UPDATE, DELETE
	kind := resource.Request.Kind.Kind              // it's object kind, may be namespace, serviceaccount, clusterrole, clusterrolebinding etc

	switch kind {
	case "ServiceAccount":
		err := handlerServiceAccounts(resource, operation, kind)
		if err != nil {
			logger.Printf("ERROR: Failed to parse ServiceAccount %s", err)
			return err
		}
	case "Namespace":
		err := handlerNamespace(resource, operation, kind)
		if err != nil {
			logger.Printf("ERROR: Failed to parse Namespace %s", err)
			return err
		}
	case "ClusterRole":
		err := handlerClusterRole(resource, operation, kind)
		if err != nil {
			logger.Printf("ERROR: Failed to parse CR %s", err)
			return err
		}
	case "ClusterRoleBinding":
		err := handlerClusterRoleBinding(resource, operation, kind)
		if err != nil {
			logger.Printf("ERROR: Failed to parse CRB %s", err)
			return err
		}
	case "RoleBinding":
		err := handlerRoleBinding(resource, operation, kind)
		if err != nil {
			logger.Printf("ERROR: Failed to parse RB %s", err)
			return err
		}
	default:
		logger.Printf("INFO: Unknown resource kind %s\n", kind)
		return nil

	}
	return nil
}

func handlerClusterRoleBinding(resource v1beta1.AdmissionReview, operation string, kind string) error {
	logger.Printf("INFO: handleClusterRoleBinding got resource kind %s\n", kind)
	logger.Printf("INFO: Requested operation is %s\n", operation)
	// get cluster role name from object
	var cr common.ClusterRoleBinding // init var with structure ClusterRoleBinding
	objectJson, err := json.Marshal(resource.Request.Object)
	if err != nil {
		logger.Printf("ERROR: Failed to marshal object: %v")
		return err
	}
	// Unpack JSON into our struct
	err = json.Unmarshal(objectJson, &cr)
	if err != nil {
		logger.Printf("ERROR: Failed to unmarshal object: %v", err)
		return err
	}
	clusterRoleName := cr.RoleRef.Name
	crbName := resource.Request.Name
	logger.Printf("INFO: Got resource kind %s\n", resource.Request.Kind.Kind)
	logger.Printf("INFO: RoleRef Name: %s\n", cr.RoleRef.Name)
	data := DataStruct{
		Kind:               kind,
		ClusterRoleBinding: crbName,
		ClusterRole:        clusterRoleName,
		Operation:          operation,
	}
	err = producer.ProducerRabbitmq(data)
	if err != nil {
		logger.Printf("ERROR: Failed to produce message: %v", err)
		return err
	}
	return nil
}

func handlerClusterRole(resource v1beta1.AdmissionReview, operation string, kind string) error {
	logger.Printf("INFO: handlerClusterRole got resource kind %s\n", kind)
	logger.Printf("INFO: Requested operation is %s\n", operation)
	clusterRoleName := resource.Request.Name // for example test-sa name for service account
	var cr common.ClusterRole                // init var with structure ClusterRole to get labels
	objectJson, err := json.Marshal(resource.Request.Object)
	if err != nil {
		logger.Println("ERROR: Failed to marshal object")
		return err
	}
	// Unpack JSON into our struct
	err = json.Unmarshal(objectJson, &cr)
	if err != nil {
		logger.Printf("ERROR: Failed to unmarshal object %s", err)
		return err
	}
	// get label
	labels := cr.Metadata.Labels

	logger.Printf("INFO: Requested resources is ClusterRole with name %s\n", clusterRoleName)

	// fil struct
	data := DataStruct{
		Kind:        kind,
		ClusterRole: clusterRoleName,
		Operation:   operation,
		Labels:      labels,
	}
	// send to queue
	err = producer.ProducerRabbitmq(data)
	if err != nil {
		logger.Printf("ERROR: Failed to produce message: %v", err)
		return err
	}
	return nil
}

func handlerNamespace(resource v1beta1.AdmissionReview, operation string, kind string) error {
	if operation == "DELETE" || operation == "CREATE" {
		requestNamespace := resource.Request.Namespace
		logger.Printf("INFO: handleNamespace got resource kind %s\n", kind)
		logger.Printf("INFO: Requested operation is %s\n", operation)
		logger.Printf("INFO: Requested resources namespace %s\n", requestNamespace)

		serviceaccountNamespace := resource.Request.Namespace
		// fill struct
		data := DataStruct{
			Kind:                    kind,
			ServiceaccountNamespace: serviceaccountNamespace,
			Operation:               operation,
		}
		// send to queue
		err := producer.ProducerRabbitmq(data)
		if err != nil {
			logger.Printf("ERROR: Failed to produce message: %v", err)
			return err
		}
	}
	return nil
}

func handlerServiceAccounts(resource v1beta1.AdmissionReview, operation string, kind string) error {
	requestName := resource.Request.Name           // for example test-sa name for service account
	requestNamespace := resource.Request.Namespace // if kind namespaced, we get namespace name
	logger.Printf("INFO: handleServiceAccounts got resource kind %s\n", kind)
	logger.Printf("INFO: Requested operation %s\n", operation)
	serviceaccount := requestName
	serviceaccountNamespace := requestNamespace
	logger.Printf("INFO: Requested resources is Service Account with name %s and namespace %s \n", serviceaccount, serviceaccountNamespace)
	data := DataStruct{
		Kind:                    kind,
		ServiceaccountNamespace: serviceaccountNamespace,
		Serviceaccount:          serviceaccount,
		Operation:               operation,
	}
	// send to queue
	err := producer.ProducerRabbitmq(data)
	if err != nil {
		logger.Printf("ERROR: Failed to produce message: %v", err)
		return err
	}
	return nil
}
func handlerRoleBinding(resource v1beta1.AdmissionReview, operation string, kind string) error {

	//Declaring and initializing two variables of type common.RoleBindingStruct to store RoleBinding-specific data.
	var rbNew, rbOld common.RoleBindingStruct
	switch operation {
	case "DELETE":
		// Unmarshal JSON data into struct
		err := json.Unmarshal(resource.Request.OldObject.Raw, &rbOld)
		if err != nil {
			logger.Println("ERROR: Failed to unmarshal old object Raw:", err)
			return err
		}
		data := DataStruct{
			Kind:            rbOld.Kind,
			Operation:       operation,
			RoleBindingData: rbOld,
		}
		err = producer.ProducerRabbitmq(data)
		if err != nil {
			logger.Printf("ERROR: Failed to produce message: %v", err)
			return err
		}
	case "CREATE":
		// Unmarshal JSON data into struct
		err := json.Unmarshal(resource.Request.Object.Raw, &rbNew) // when operation crate or update we get data from Object.Raw
		if err != nil {
			logger.Println("ERROR: Failed to unmarshal object Raw:", err)
			return err
		}
		data := DataStruct{
			Kind:            rbNew.Kind,
			Operation:       operation,
			RoleBindingData: rbNew,
		}
		err = producer.ProducerRabbitmq(data)
		if err != nil {
			logger.Printf("ERROR: Failed to produce message: %v", err)
			return err
		}
	case "UPDATE":
		// why we check UPDATE and compare data?
		// because k8s every 15 minute change metadata for rolebinding and we have to check if something change
		// issue: we get too much messages about rolebinding update
		// Unmarshal JSON data into struct
		err := json.Unmarshal(resource.Request.OldObject.Raw, &rbOld)
		if err != nil {
			logger.Println("ERROR: Failed to unmarshal old object Raw:", err)
			return err
		}

		err = json.Unmarshal(resource.Request.Object.Raw, &rbNew)
		if err != nil {
			logger.Println("ERROR: Failed to unmarshal object Raw:", err)
			return err
		}

		// Check changes for subjects and roleRef
		if reflect.DeepEqual(rbOld.RoleRef, rbNew.RoleRef) && !compareSubjects(rbOld.Subjects, rbNew.Subjects) {
			return nil
		}
		logger.Println("INFO:  Changes in subjects or roleRef for rolebinding")
		data := DataStruct{
			Kind:            rbNew.Kind,
			Operation:       operation,
			RoleBindingData: rbNew,
		}
		err = producer.ProducerRabbitmq(data)
		if err != nil {
			logger.Printf("ERROR: Failed to produce message: %v", err)
			return err
		}
	default:
		logger.Printf("WARNING: Unknown operation type '%s'\n", operation)
		return fmt.Errorf("unknown operation type")

	}
	return nil

	/* PREVIOUS CODE WHICH WAS USED
	logger.Printf("INFO: handleRoleBinding got resource kind %s\n", kind)
	if resource.Request.Object.Raw == nil { //DELETE
		var rbOld common.RoleBindingStruct
		// Unmarshal JSON data into struct
		err := json.Unmarshal(resource.Request.OldObject.Raw, &rbOld)
		if err != nil {
			logger.Println("ERROR: Failed to unmarshal old object Raw:", err)
			return err
		}
		data := DataStruct{
			Kind:            rbOld.Kind,
			Operation:       operation,
			RoleBindingData: rbOld,
		}
		err = producer.ProducerRabbitmq(data)
		if err != nil {
			logger.Printf("ERROR: Failed to produce message: %v", err)
			return err
		}
	} else { // CREATE
		var rb common.RoleBindingStruct
		// Unmarshal JSON data into struct
		err := json.Unmarshal(resource.Request.Object.Raw, &rb) // when operation crate or update we get data from Object.Raw
		if err != nil {
			logger.Println("ERROR: Failed to unmarshal object Raw:", err)
			return err
		}
		data := DataStruct{
			Kind:            rb.Kind,
			Operation:       operation,
			RoleBindingData: rb,
		}
		err = producer.ProducerRabbitmq(data)
		if err != nil {
			logger.Printf("ERROR: Failed to produce message: %v", err)
			return err
		}
	}
	return nil
	*/
}

/*

	/*
			// Get resources name and namespace from OldObject.Raw DELETE operation
			if resource.Request.Object.Raw == nil {
				var rbOld common.RoleBindingStruct
				// Unmarshal JSON data into struct
				err := json.Unmarshal(resource.Request.OldObject.Raw, &rbOld)
				if err != nil {
					log.Println("Failed to unmarshal old object Raw:", err)
					return
				}
				nameOldRb := rbOld.Metadata.Name
				namespaceOldRb := rbOld.Metadata.Namespace
				log.Printf("Name for rolebinding which one we should delete %s", nameOldRb)
				log.Printf("Namespace for rolebinding which one we should delete %s", namespaceOldRb)

				// Call function OperateRb with name rolebinding which one we need to del and with namespace name
				resourcemanager.OperateRb(rbOld, operation, nameOldRb, namespaceOldRb)
			} else { // CREATE operation
				var rb common.RoleBindingStruct
				// Unmarshal JSON data into struct
				err := json.Unmarshal(resource.Request.Object.Raw, &rb) // when operation crate or update we get data from Object.Raw
				if err != nil {
					log.Println("Failed to unmarshal object Raw:", err)
					return
				}
				log.Printf("Got resource kind %s\n", kind)
				data := DataStruct{
					Kind:            kind,
					Operation:       operation,
					RoleBindingData: &rb,
				}
				producer.ProducerRabbitmq(data)
				// Call OperateRb function with empty nameOldRb and namespaceOldRb
				//resourcemanager.OperateRb(rb, operation, "", "")

			}



How looks like RoleBinding
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: example-role-binding
  namespace: default
subjects:
- kind: User
  name: example-user # Имя пользователя, которому вы хотите предоставить доступ
  apiGroup: rbac.authorization.k8s.io
roleRef:
  kind: Role
  name: example-role # Название роли, которую вы хотите привязать
  apiGroup: rbac.authorization.k8s.io
*/

/* example struct AdmissionRequest
some changes
{
  "UID": "f37a3d76-042b-4f1e-90c2-c096de7c6525",
  "Kind": "ClusterRoleBinding",
  "Resource": {
    "Group": "rbac.authorization.k8s.io",
    "Version": "v1",
    "Resource": "clusterrolebindings"
  },
  "SubResource": "",
  "Name": "test-sa-istio-opera-1nd-line-support-crbc",
  "Namespace": "",
  "Operation": "CREATE",
  "UserInfo": {
    "Username": "kubernetes-admin",
    "Groups": [
      "system:masters",
      "system:......

Create service account
apiVersion: admission.k8s.io/v1beta1
kind: AdmissionReview
request:
  uid: f4b82a04-f20c-11ea-bcd7-0242ac110002
  kind:
    group: ""
    version: v1
    kind: ServiceAccount
  resource:
    group: ""
    version: v1
    resource: serviceaccounts
  requestKind:
    group: ""
    version: v1
    kind: ServiceAccount
  requestResource:
    group: ""
    version: v1
    resource: serviceaccounts
  name: my-serviceaccount
  namespace: default
  operation: CREATE
  userInfo:
    username: system:serviceaccount:kube-system:default
    groups:
    - system:authenticated
  object:
    apiVersion: v1
    kind: ServiceAccount
    metadata:
      name: my-serviceaccount
      namespace: default
    secrets: []


var rb RoleBinding
Здесь объявляется переменная rb типа RoleBinding
---

objectJson, err := json.Marshal(resource.Request.Object)

Этот фрагмент кода делает следующее:
- json.Marshal — функция, которая преобразует структуру данных Go в формат JSON и возвращает срез байтов ([]byte) и ошибку (error), если что-то пошло не так.
- resource.Request.Object — это объект, который нужно сериализовать в JSON. Предположительно, это какая-то сложная структура данных,
  которая должна быть представлена в виде JSON.
---
err = json.Unmarshal(objectJson, &rb)
После успешного преобразования объекта в JSON, мы хотим обратно распаковать эти данные в структуру RoleBinding, которую объявили ранее.
- json.Unmarshal — функция, которая принимает JSON-данные (в данном случае objectJson) и пытается распаковать их в переданный указатель (&rb).
---
Итог:
1. Объявляем переменную rb типа RoleBinding.
2. Преобразуем объект resource.Request.Object в JSON.
3. Если ошибок нет, пытаемся распаковать JSON обратно в структуру RoleBinding.
4. Если возникают ошибки на любом этапе, выводим сообщение и возвращаемся из функции.
Таким образом, этот код занимается конвертацией объекта в JSON и обратным процессом — извлечением данных из JSON и помещением их в структуру.

*/
