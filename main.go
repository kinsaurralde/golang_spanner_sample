package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"cloud.google.com/go/spanner"
	database "cloud.google.com/go/spanner/admin/database/apiv1"
	databasepb "google.golang.org/genproto/googleapis/spanner/admin/database/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	projectID  = "span-cloud-testing"
	instanceID = "kinsaurralde-test"
	databaseID = "rain"
	tableName  = "GoLangTable"
)

func main() {
	log.Println("Starting Spanner write application...")

	numIterations := flag.Int("iterations", 5, "Number of iterations to write records to Spanner")
	flag.Parse()

	ctx := context.Background()
	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, databaseID)

	var client *spanner.Client
	var err error

	client, err = spanner.NewClient(ctx, dbPath)
	if err != nil {
		log.Fatalf("Failed to create Spanner client: %v", err)
	}
	defer client.Close()

	// Create table if it doesn't exist
	// if err := createTable(ctx, client); err != nil {
	// 	log.Fatalf("Failed to create table: %v", err)
	// }

	ticker := time.NewTicker(1000 * time.Millisecond)
	defer ticker.Stop()

	var iteration int64 = 0
	for ; iteration < int64(*numIterations); iteration++ {
		<-ticker.C                                                    // Wait for the ticker before writing
		if err := writeRecord(ctx, client, iteration+1); err != nil { // Start key from 1
			log.Printf("Failed to write record: %v", err)
		}
	}
	log.Printf("Finished writing %d records to Spanner.", *numIterations)
}

func createTable(ctx context.Context, client *spanner.Client) error {
	adminClient, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		return err
	}
	defer adminClient.Close()

	op, err := adminClient.UpdateDatabaseDdl(ctx, &databasepb.UpdateDatabaseDdlRequest{
		Database: fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, databaseID),
		Statements: []string{
			fmt.Sprintf("CREATE TABLE %s (Key INT64, LastUpdated INT64) PRIMARY KEY (Key)", tableName),
		},
	})
	if err != nil {
		// If the table already exists, we can ignore the error.
		if status.Code(err) == codes.AlreadyExists {
			log.Printf("Table %s already exists.", tableName)
			return nil
		}
		return err
	}
	return op.Wait(ctx)
}

func writeRecord(ctx context.Context, client *spanner.Client, key int64) error {
	m := []*spanner.Mutation{
		spanner.InsertOrUpdate(tableName, []string{"Key", "LastUpdated"}, []interface{}{key, time.Now().Unix()}),
	}
	_, err := client.Apply(ctx, m)
	if err != nil {
		return err
	}
	log.Printf("Successfully wrote record to Spanner with Key: %d", key)
	return nil
}
