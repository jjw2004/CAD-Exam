/* eslint-disable import/extensions, import/no-absolute-path */
import { DynamoDBStreamHandler } from "aws-lambda";
import { UpdateCommand } from "@aws-sdk/lib-dynamodb";
import { unmarshall } from "@aws-sdk/util-dynamodb";
import { Order } from "../shared/types";
import { createDDbDocClient } from "../shared/db";

const ddbDocClient = createDDbDocClient();

// Q5 Part B lambdaD is triggered directly by the Orders table's stream. Each stream record describes one change to the table the new item is in
// record.dynamodb.NewImage, in DynamoDB's attribute-value format.
export const handler: DynamoDBStreamHandler = async (event) => {
  console.log("Event ", JSON.stringify(event));
  for (const record of event.Records) {
    // Only new orders (INSERT) should update ticketsSold
    if (record.eventName === "INSERT" && record.dynamodb?.NewImage) {
      const order = unmarshall(record.dynamodb.NewImage as any) as Order;
      console.log("New order ", JSON.stringify(order));

      // ticketsSold += quantity
      // ADD also works for events that have no ticketsSold attribute yet (e.g. events added by lambdaA) it treats the missing value as 0.
      await ddbDocClient.send(
        new UpdateCommand({
          TableName: process.env.TABLE_NAME,
          Key: {
            id: order.detail.eventId,
          },
          UpdateExpression: "ADD ticketsSold :quantity",
          ExpressionAttributeValues: {
            ":quantity": order.detail.quantity,
          },
        })
      );
    }
  }
};
