package resourcemanager

import (
	"go.mongodb.org/mongo-driver/bson"
	"golang.org/x/net/context"
	"grabber/pkg/common"
	"grabber/pkg/mongoinit"
	"k8s.io/apimachinery/pkg/util/json"
	"log"
	"os"
	"strings"
)

var (
	logger = log.New(os.Stdout, "", log.LstdFlags|log.Lshortfile)

	// INFO:
	// ERROR:
)

func OperateSa(serviceAccountNamespace, serviceAccount, operation string) error {

	client, err := mongoinit.InitMongoDB()
	if err != nil {
		logger.Println("ERROR: Failed to connect to MongoDB:", err)
		return err
	}

	logger.Printf("INFO:  OperateSa started and getting parameters: Namespace %s Service Account %s\n", serviceAccountNamespace, serviceAccount)

	collection := client.Database(common.Dbname).Collection(common.CollectNsSa)

	// operations with service account "default" after create namespace or delete namespace discard any changes
	if serviceAccount == "default" && (operation == "DELETE" || operation == "CREATE" || operation == "UPDATE") {
		// Note: for such condition need to use ()
		logger.Printf("INFO: operation create, delete or update for service account \"default\". Namespace %s with service account \"default\" already exist\n", serviceAccountNamespace)
		// very important return nil for rabbitmq !!! without it rabbitmq will be hold message in queue
		return nil
		// for new service accounts
	} else if operation == "CREATE" {
		logger.Println("INFO: For each new service account, we create record \"namespace_name: service_account_name\"")

		filterInsert := bson.M{
			"namespace":      serviceAccountNamespace,
			"serviceaccount": serviceAccount,
		}

		// for single document
		insertOneRes, err := collection.InsertOne(context.TODO(), filterInsert)
		if err != nil {
			// if it's duplicate key (E11000), ignore it,
			if strings.Contains(err.Error(), "duplicate key") {
				logger.Printf("WARNING: Document already exists in the collection: %v\n", err)
				return nil
			}
			logger.Println("ERROR: Failed to create record for service account:", err)
			return err
		}
		logger.Printf("INFO: Inserted a new document with ID: %v\n", insertOneRes.InsertedID)
		// for service account and namespace which one already present in table
	} else if operation == "DELETE" {
		logger.Printf("INFO: Service account %s will be deleted\n", serviceAccount)

		// filter for delete
		filterDelete := bson.M{
			"namespace":      serviceAccountNamespace,
			"serviceaccount": serviceAccount,
		}
		// for one document
		deleteResult, err := collection.DeleteOne(context.TODO(), filterDelete)
		if err != nil {
			logger.Printf("ERROR: Failed to delete service account\n %v\n", err)
			return err
		}

		// count how much deleted
		if deleteResult.DeletedCount == 0 {
			logger.Printf("WARNING: No matching document found for deletion in namespace %s, service account %s\n",
				serviceAccountNamespace, serviceAccount)
		} else {
			logger.Printf("INFO: Successfully deleted %d document(s)\n", deleteResult.DeletedCount)
		}
	} else {
		logger.Println("INFO: Update operation no changes for collection")
		return nil
	}
	return nil
}

// OperateNs got Namespaces and operation
func OperateNs(serviceAccountNamespace, operation string) error {

	client, err := mongoinit.InitMongoDB()
	if err != nil {
		logger.Println("ERROR: Failed to connect to MongoDB:", err)
		return err
	}

	collection := client.Database(common.Dbname).Collection(common.CollectNsSa)

	// logic create or delete namespace with service accounts
	if operation == "CREATE" {
		logger.Println("INFO: Namespace does not exists in table creating")

		filterInsert := bson.M{
			"namespace":      serviceAccountNamespace,
			"serviceaccount": "default", // Note: if we create any namespace, by default will be created service account "default"
		}

		insertOneRes, err := collection.InsertOne(context.TODO(), filterInsert)
		if err != nil {
			// if it's duplicate key (E11000), ignore it,
			if strings.Contains(err.Error(), "duplicate key") {
				logger.Printf("WARNING: Document already exists in the collection: %v\n", err)
				return nil
			}
			logger.Printf("ERROR: Failed to create record for service account\n%v\n", err)
			return err
		}

		logger.Printf("INFO: Inserted a new document with ID: %v\n", insertOneRes.InsertedID)
	} else if operation == "DELETE" {

		logger.Printf("INFO: Namespace %s will be deleted\n", serviceAccountNamespace)

		filterDelete := bson.M{
			"namespace": serviceAccountNamespace,
		}

		// Note: there are we use DeleteMany, because we need to delete all records with this namespace with their service accounts
		deleteResult, err := collection.DeleteMany(context.TODO(), filterDelete)
		if err != nil {
			logger.Printf("ERROR: Failed to delete namespace %s:\n%v\n", serviceAccountNamespace, err)
			return err
		}
		if deleteResult.DeletedCount > 0 {
			logger.Printf("INFO: Successfully deleted %d document(s)\n", deleteResult.DeletedCount)
		} else {
			logger.Printf("WARNING: No matching documents found for deletion in namespace %s\n", serviceAccountNamespace)
		}
		/*} else {
			logger.Println("INFO: Update operation no changes for collection")
			return nil
		}

		*/
		return nil
	}
	return nil
}

// OperateCr got ClusterRole, operation and labels
func OperateCr(clusterRoleName string, labels map[string]string, operation string) error {

	logger.Printf("INFO:  OperateCr got Cluster Role %s\n", clusterRoleName)

	client, err := mongoinit.InitMongoDB()
	if err != nil {
		logger.Println("ERROR: Failed to connect to MongoDB:", err)
		return err
	}

	collection := client.Database(common.Dbname).Collection(common.CollectCr)

	if operation == "CREATE" {
		logger.Println("INFO: Cluster Role does not exists in table, creating")

		// filter for insert
		filterInsert := bson.M{
			"metadata": bson.M{
				"name":   clusterRoleName,
				"labels": labels,
			},
		}

		// for single document
		insertOneRes, err := collection.InsertOne(context.TODO(), filterInsert)
		if err != nil {
			// if it's duplicate key (E11000), ignore it,
			if strings.Contains(err.Error(), "duplicate key") {
				logger.Printf("WARNING: Document already exists in the collection: %v\n", err)
				return nil
			}
			logger.Printf("ERROR: Failed to create record for cluster role %s\n%v\n", clusterRoleName, err)
			return err
		}
		// logging result
		logger.Printf("INFO: Inserted a new document with ID: %v\n", insertOneRes.InsertedID)
	} else if operation == "DELETE" {
		logger.Printf("INFO: Cluster role %s will be deleted\n", clusterRoleName)

		// filter for delete
		filterDelete := bson.M{"metadata.name": clusterRoleName}

		deleteCrRes, err := collection.DeleteOne(context.TODO(), filterDelete)
		if err != nil {
			logger.Printf("ERROR: Failed to delete cluster role %s:\n%v\n", clusterRoleName, err)
			return err
		}
		// logging result
		logger.Printf("INFO: %v document is deleted", deleteCrRes.DeletedCount)

	} else if operation == "UPDATE" {
		logger.Println("INFO: Operation UPDATE for cluster role, we watch only labels for Cluster Role")

		// Create filter for search
		filterFind := bson.M{"metadata.name": clusterRoleName}

		// Choose what we need update
		update := bson.M{
			"$set": bson.M{
				"metadata.labels": labels,
			},
		}
		// Update exec
		result, err := collection.UpdateOne(
			context.TODO(),
			filterFind,
			update,
		)
		if err != nil {
			// if it's duplicate key (E11000), ignore it,
			if strings.Contains(err.Error(), "duplicate key") {
				logger.Printf("WARNING: Document already exists in the collection: %v\n", err)
				return nil
			}
			logger.Printf("ERROR: Failed to update cluster role %s\n%v\n", clusterRoleName, err)
			return err
		}
		logger.Printf("INFO: Updated documents: %d\n", result.ModifiedCount)

	} else {
		logger.Println("WARNING: Unknown operation")
	}
	return nil
}

// OperateCrb got ClusterRoleBinding and ClusterRole
func OperateCrb(crbName, crName, operation string) error {

	client, err := mongoinit.InitMongoDB()
	if err != nil {
		logger.Printf("ERROR: Failed to connect to MongoDB:%v", err)
		return err
	}

	logger.Printf("INFO: OperateCrb got ClusterRoleBinding %s and ClusterRole %s\n", crbName, crName)

	collection := client.Database(common.Dbname).Collection(common.CollectCrbCr)

	if operation == "CREATE" {
		logger.Println("INFO: ClusterRoleBinding does not exists in table, creating")

		filterInsert := bson.M{
			"metadata": bson.M{
				"name": crbName,
			},
			"roleRef": bson.M{
				"name": crName,
			},
		}

		// for single document
		insertOneRes, err := collection.InsertOne(context.TODO(), filterInsert)
		if err != nil {
			// if it's duplicate key (E11000), ignore it,
			if strings.Contains(err.Error(), "duplicate key") {
				logger.Printf("WARNING: Document already exists in the collection: %v\n", err)
				return nil
			}
			logger.Printf("ERROR: Failed to create record for ClusterRoleBinding %s\n%v\n", crbName, err)
			return err
		}
		// logging result
		logger.Printf("INFO: Inserted a new document with ID: %v\n", insertOneRes.InsertedID)
	} else if operation == "DELETE" {

		logger.Printf("INFO: ClusterRoleBinding  %s will be deleted\n", crbName)

		// filter for delete
		filterDelete := bson.M{
			"metadata": bson.M{
				"name": crbName,
			},
		}

		deleteNsRes, err := collection.DeleteOne(context.TODO(), filterDelete)
		if err != nil {
			logger.Printf("ERROR: Failed to delete ClusterRoleBinding %s:\n%v\n", crbName, err)
			return err
		}
		// logging result
		logger.Printf("INFO: %v Document is deleted\n", deleteNsRes.DeletedCount)

	} else {
		logger.Println("INFO: Operation update for ClusterRoleBinding, we watch only ClusterRoleBinding name")
		return nil
	}
	return nil
}

func OperateRb(rbInt interface{}, operation string) error {

	var rb common.RoleBindingStruct

	// Marshall interface rb to json
	data, err := json.Marshal(rbInt)
	if err != nil {
		logger.Printf("ERROR: Failed to marshal JSON: %v", err)
		return err
	}

	// Unmarshall json to struct
	err = json.Unmarshal(data, &rb)
	if err != nil {
		logger.Printf("ERROR: Failed to unmarshal JSON: %v\n", err)
		return err
	}

	client, err := mongoinit.InitMongoDB()
	if err != nil {
		logger.Printf("ERROR: Failed to connect to MongoDB: %v", err)
		return err
	}
	collection := client.Database(common.Dbname).Collection(common.CollectRb)

	if operation == "CREATE" {
		logger.Printf("INFO: RoleBinding %s creating", rb.Metadata.Name)

		filterInsert := bson.M{
			"metadata": bson.M{
				"name":      rb.Metadata.Name,
				"namespace": rb.Metadata.Namespace,
			},
			"roleRef": bson.M{
				"kind": rb.RoleRef.Kind,
				"name": rb.RoleRef.Name,
			},
			"subjects": rb.Subjects,
		}

		// for single document
		insertOneRes, err := collection.InsertOne(context.TODO(), filterInsert)
		if err != nil {
			// if it's duplicate key (E11000), ignore it,
			if strings.Contains(err.Error(), "duplicate key") {
				logger.Printf("WARNING: Document already exists in the collection: %v\n", err)
				return nil
			}
			logger.Printf("ERROR: Failed to create record for RoleBinding %s\n%v\n", rb.Metadata.Name, err)
			return err
		}
		// logging result
		logger.Printf("INFO: Inserted a new document with ID: %v\n", insertOneRes.InsertedID)
	} else if operation == "DELETE" {

		logger.Printf("INFO: RoleBinding %s for namespace %s will be deleted\n", rb.Metadata.Name, rb.Metadata.Namespace)

		// filter for delete
		filterDelete := bson.M{
			"metadata.name":      rb.Metadata.Name,
			"metadata.namespace": rb.Metadata.Namespace}
		/*
			`bson.M` не гарантирует сохранения порядка ключей при сериализации в JSON/BSON.
			MongoDB хранит данные в виде документов BSON, где порядок полей может отличаться от исходного
			представления структуры в Go-коде.
			получаем проблему не рабочего filterDelete или filterUpdate:
			metadata: { name: 'test', namespace: 'subjects' }
			metadata: { namespace: 'subjects', name: 'test1' },
			решение указывать полные ключи:
			filterDelete := bson.M{
			"metadata.name":     rb.Metadata.Name,
			"metadata.namespace": rb.Metadata.Namespace,}

			вот с таким фильтром походу я и ловил ошибку ошибку удаления документа, пиздец я тупой
			filterDelete := bson.M{
			"metadata": bson.M{
			"name":      rb.Metadata.Name,
			"namespace": rb.Metadata.Namespace,},
		*/
		logger.Printf("INFO: Delete Filter: %v ", filterDelete)
		// Note: we need to use namespace and name, without it after deleteOne will be deleted only first document with name,
		// but we know that rolebinding it is namespaced object

		// Retry for delete operation, because smt we get "0 Document is deleted"

		// Try to delete
		deleteResult, err := collection.DeleteOne(context.TODO(), filterDelete)
		if err != nil {
			logger.Printf("ERROR: Failed to delete document: %v\n", err)
			return err
		}

		// logging
		logger.Printf("INFO: %v Document is deleted\n", deleteResult.DeletedCount)

	} else if operation == "UPDATE" {
		logger.Printf("INFO: RoleBinding %s updating", rb.Metadata.Name)
		// Create filter for search
		filterFind := bson.M{
			"metadata.name":      rb.Metadata.Name,
			"metadata.namespace": rb.Metadata.Namespace,
		}
		logger.Printf("INFO: find filter %v \n", filterFind)
		/*
			update := bson.M{
			"$set": bson.M{
			"metadata.labels": labels,
			},
			}
		*/
		// Choose what we need update
		filterUpdate := bson.M{
			"$set": bson.M{"subjects": rb.Subjects},
		}
		// Update exec
		result, err := collection.UpdateOne(
			context.TODO(),
			filterFind,
			filterUpdate,
		)
		if err != nil {
			// if it's duplicate key (E11000), ignore it,
			if strings.Contains(err.Error(), "duplicate key") {
				logger.Printf("WARNING: Document already exists in the collection: %v\n", err)
				return nil
			}
			logger.Printf("ERROR: %v", err)
			return err
		}
		logger.Printf("INFO: Updated documents: %d\n", result.ModifiedCount)
	} else {
		logger.Println("INFO: Unknown operation")
		return nil
	}
	return nil
}

/* filter for search by slice
filter := bson.D{
    {"namespace", serviceAccountNamespace},  // string with name
    {"service_accounts", bson.D{{ "$in", []string{serviceAccount} }}},  // check in slice
}
*/
