/* eslint-disable import/extensions, import/no-absolute-path */
import { SQSHandler } from "aws-lambda";
import { PutCommand } from "@aws-sdk/lib-dynamodb";
import { Order } from "../shared/types";
import { createDDbDocClient } from "../shared/db";

const ddbDocClient = createDDbDocClient(); 
// Q4 lambdaC receives batches of order messages from OrdersQ. The messages pass from SNS on to SQS, so there are two parsing operations.
export const handler: SQSHandler = async (event) => {
  console.log("Event ", JSON.stringify(event));
  for (const record of event.Records) {
    const recordBody = JSON.parse(record.body); // Parse SQS message
    const order: Order = JSON.parse(recordBody.Message); // Parse SNS message
    console.log("Order ", JSON.stringify(order));

    await ddbDocClient.send(
      new PutCommand({
        TableName: process.env.TABLE_NAME,
        Item: {
          ...order,
          timeStamp: new Date().toString(),
        },
      })
    );
  }
};
