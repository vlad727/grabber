package insertdata

import (
	"context"
	_ "github.com/jackc/pgx/v4"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"grabber/pkg/common"
	"log"
	"os"
	"strings"
	"time"
)

var (
	logger = log.New(os.Stdout, "", log.LstdFlags|log.Lshortfile)
	// INFO:
	// ERROR:
)

func SetIndexCrbCr(client *mongo.Client) error {
	// choose database and collection
	collectionnmapcrbcr := client.Database(common.Dbname).Collection(common.CollectCrbCr)
	// Set uniq index on metadata.name
	indexModel := mongo.IndexModel{
		Keys: bson.D{
			bson.E{"metadata.name", 1}, // Field metadata.name in ascending order
		},
		Options: options.Index().
			SetUnique(true).                  // Unique index
			SetName("unique_metadata_index"), // Name for index
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := collectionnmapcrbcr.Indexes().CreateOne(ctx, indexModel)
	if err != nil {
		logger.Println("ERROR: Failed to create index: %v", err)
		return err
	}
	logger.Println("INFO: Index for cluster role bindings and cluster roles created")
	return nil
}
func SetIndexNsSa(client *mongo.Client) error {
	// choose database and collection
	collectionslmapnssa := client.Database(common.Dbname).Collection(common.CollectNsSa)
	// Set uniq index for namespace and serviceaccount
	indexModel := mongo.IndexModel{
		Keys: bson.D{
			bson.E{"namespace", 1},
			bson.E{"serviceaccount", 1},
		},
		Options: options.Index().
			SetUnique(true).                  // Unique index
			SetName("unique_metadata_index"), // Name for index
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := collectionslmapnssa.Indexes().CreateOne(ctx, indexModel)
	if err != nil {
		logger.Println("ERROR: Failed to create index: %v", err)
		return err
	}
	logger.Println("INFO: Index for namespace and serviceaccount created")
	return nil
}

func SetIndexCr(client *mongo.Client) error {

	// choose database and collection
	collectionslcr := client.Database(common.Dbname).Collection(common.CollectCr)

	// Set uniq index on metadata.name
	indexModel := mongo.IndexModel{
		Keys: bson.D{
			bson.E{"metadata.name", 1}, // Field metadata.name in ascending order
		},
		Options: options.Index().
			SetUnique(true).                  // Unique index
			SetName("unique_metadata_index"), // Name for index
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := collectionslcr.Indexes().CreateOne(ctx, indexModel)
	if err != nil {
		logger.Println("ERROR: Failed to create index: %v", err)
		return err
	}
	logger.Println("INFO: Index for ClusterRole created")
	return nil
}

func SetIndexRb(client *mongo.Client) error {

	// choose database and collection
	collectionrb := client.Database(common.Dbname).Collection(common.CollectRb)
	// Create uniq index for 'metadata.name' and 'metadata.namespace'
	indexModel := mongo.IndexModel{
		Keys: bson.D{
			bson.E{"metadata.name", 1},      // Field metadata.name
			bson.E{"metadata.namespace", 1}, // Field metadata.namespace
		},
		Options: options.Index().
			SetUnique(true).                  // Unique index
			SetName("unique_metadata_index"), // Name for index
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := collectionrb.Indexes().CreateOne(ctx, indexModel)
	if err != nil {
		logger.Println("ERROR: Failed to create index: %v", err)
		return err
	}
	/* show indexes
	   use k8s-data
	   db.rb.getIndexes()
	*/
	logger.Println("INFO: Index for rolebinding created")
	return nil
}

// InsertNsSa func create query to insert data to database
func InsertNsSa(slMapNsSa []map[string]string, client *mongo.Client) error {

	logger.Println("INFO: InsertNsSa  started ")

	// choose database and collection
	collectionslmapnssa := client.Database(common.Dbname).Collection(common.CollectNsSa)

	// create empty interface for inserting
	var docSlMapNsSa []interface{}

	// iterate over map
	for _, el := range slMapNsSa {
		for ns, sa := range el {

			// create document for insert
			document := bson.D{
				{"namespace", ns},      // key will be 'namespace'
				{"serviceaccount", sa}, // value will be 'service_accounts'
			}
			// append document to slice
			docSlMapNsSa = append(docSlMapNsSa, document)
		}
	}

	// Insert many docs options, allow to insert documents except duplicates !!!
	// means just skip duplicates and insert only unique
	// without these options it will return error and not insert any documents
	insertOpts := options.InsertMany().SetOrdered(false)

	insertSlNSa, err := collectionslmapnssa.InsertMany(context.TODO(), docSlMapNsSa, insertOpts)
	if err != nil {
		// if it's duplicate key (E11000), ignore it,
		if strings.Contains(err.Error(), "duplicate key") {
			logger.Printf("WARNING: Document already exists in the collection: %v\n", err)
			return nil
		}

		// any another error, return error
		logger.Printf("ERROR: Failed to insert documents: %v\n", err)
		return err
	}

	logger.Printf("INFO: Inserted documents %d into collection NSSA\n", len(insertSlNSa.InsertedIDs))
	logger.Println("INFO: InsertNsSa completed")
	return nil
}

func InsertCrbCr(mapCrbCr map[string]string, client *mongo.Client) error {

	logger.Println("INFO: InsertCrbCr started")
	// ---------------------------------------------------------------------------------------
	// map cluster role bindings and cluster role
	// ---------------------------------------------------------------------------------------

	// choose database and collection
	collectionnmapcrbcr := client.Database(common.Dbname).Collection(common.CollectCrbCr)

	// slice for inserting data
	var docMapCrbCr []interface{}

	for crb, cr := range mapCrbCr {
		// Create a BSON document for ClusterRoleBinding use for it bson.M
		document := bson.M{
			"metadata": bson.M{
				"name": crb,
			},
			"roleRef": bson.M{
				"name": cr,
			},
		}

		docMapCrbCr = append(docMapCrbCr, document)
	}
	/* if you want to extend document with field subjects
	   document := bson.M{
	         "metadata": bson.M{
	             "name": crb,
	         },
	         "roleRef": bson.M{
	             "name": cr,
	         },
	         // Добавляем новое поле subjects
	         "subjects": []bson.M{
	             {
	                 "kind": "ServiceAccount",
	                 "name": "sa-test",
	                 "namespace": "default",
	             },
	         },
	     }
	*/

	// Insert many docs options, allow to insert documents except duplicates !!!
	// means just skip duplicates and insert only unique
	// without these options it will return error and not insert any documents
	insertOpts := options.InsertMany().SetOrdered(false)
	// Insert many docs
	insertMapCrbCrResult, err := collectionnmapcrbcr.InsertMany(context.TODO(), docMapCrbCr, insertOpts)
	if err != nil {
		// if it's duplicate key (E11000), ignore it,
		if strings.Contains(err.Error(), "duplicate key") {
			logger.Printf("WARNING: Document already exists in the collection: %v\n", err)
			return nil
		}

		// any another error, return error
		logger.Printf("ERROR: Failed to insert documents: %v\n", err)
		return err
	}
	logger.Printf("INFO: Inserted documents %d collection crbcr\n", len(insertMapCrbCrResult.InsertedIDs))
	return nil
}

func ClusterRoleInsert(slCr []common.ClusterRole, client *mongo.Client) error {
	logger.Println("INFO: ClusterRoleInsert started ")
	// choose database and collection
	collectionslcr := client.Database(common.Dbname).Collection(common.CollectCr)

	// slice for inserting data
	var docSlCr []interface{}

	for _, cr := range slCr {
		// create doc for inserting
		document := bson.M{
			"metadata": bson.M{
				"name":   cr.Metadata.Name,
				"labels": cr.Metadata.Labels,
			},
		}
		docSlCr = append(docSlCr, document)
	}

	// Insert many docs options, allow to insert documents except duplicates !!!
	// means just skip duplicates and insert only unique
	// without these options it will return error and not insert any documents
	insertOpts := options.InsertMany().SetOrdered(false)

	// Insert many docs
	insertSlCrResult, err := collectionslcr.InsertMany(context.TODO(), docSlCr, insertOpts)
	if err != nil {
		// if it's duplicate key (E11000), ignore it,
		if strings.Contains(err.Error(), "duplicate key") {
			logger.Printf("WARNING: Document already exists in the collection: %v\n", err)
			return nil
		}

		// any another error, return error
		logger.Printf("ERROR: Failed to insert documents: %v\n", err)
		return err
	}

	logger.Printf("INFO: Inserted documents %d collection cr\n", len(insertSlCrResult.InsertedIDs))
	return nil
}

// RoleBindingInsert func get RoleBinding data from struct and insert to database
// Note: we need to import getdata package because it already contains struct RoleBindingStruct
func RoleBindingInsert(rbs []common.RoleBindingStruct, client *mongo.Client) error {

	logger.Println("INFO: RoleBindingInsert started ")

	// choose database and collection
	collectionrb := client.Database(common.Dbname).Collection(common.CollectRb)

	// slice for inserting data
	var docRb []interface{}

	for _, rb := range rbs {
		// create doc for inserting
		document := bson.M{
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
		docRb = append(docRb, document)
		/*
				### how it looks like in document mongodb ###
				  {
				    _id: ObjectId('67dc38e50f6f580739adcc31'),
				    metadata: { name: 'test', namespace: 'subjects' },
				    roleRef: { kind: 'ClusterRole', name: 'admin' },
				    subjects: [
				      { kind: 'User', name: 'vlad727' },
				      { kind: 'User', name: 'ose.test.user' },
				      { kind: 'User', name: 'vasya' }
				    ]
				  }
			### it's BSON not json, it looks like struct in golang or yaml ###
		*/
	}

	// Insert many docs options, allow to insert documents except duplicates !!!
	// means just skip duplicates and insert only unique
	// without these options it will return error and not insert any documents
	insertOpts := options.InsertMany().SetOrdered(false)

	// Insert many docs
	insertRbResult, err := collectionrb.InsertMany(context.TODO(), docRb, insertOpts)
	if err != nil {
		// if it's duplicate key (E11000), ignore it,
		if strings.Contains(err.Error(), "duplicate key") {
			logger.Printf("WARNING: Document already exists in the collection: %v\n", err)
			return nil
		}

		// any another error, return error
		logger.Printf("ERROR: Failed to insert documents: %v\n", err)
		return err
	}

	logger.Printf("INFO: Inserted documents %d collection rb\n", len(insertRbResult.InsertedIDs))

	/* How data looks inside mongoDB
	  _id: ObjectId('67d02f284e3030f97d84fb88'),
	  RbName: 'test',
	  RbNs: 'subjects',
	  RoleRefKind: 'ClusterRole',
	  RoleRefName: 'admin',
	  Subjects: [
	    { kind: 'User', name: 'vlad727' },
	    { kind: 'User', name: 'ose.test.user' },
	    { kind: 'User', name: 'vasya' }
	  ]
	}
	*/
	return nil

}

/* if we use map[string]interface{}
our data in collection
{
  "_id": "67d97546267b7406685c1354",
  "namespace": "bridge-box-console",
  "serviceaccount": "console"
}
our data in result
map[string]interface{}{
  "_id":       "67d97546267b7406685c1354",
  "namespace": "bridge-box-console",
  "serviceaccount": "console",
}

взаимодействия с MongoDB происходит через драйвер Go, аннотация bson: определяет, каким
образом поля структуры будут сопоставляться с полями документа в базе данных
таким образом service_accounts != serviceaccount
*/
