/* eslint-disable import/extensions, import/no-absolute-path */
import { SNSHandler } from "aws-lambda";
import { PutCommand } from "@aws-sdk/lib-dynamodb";
import { DBEventItem, Event, EventType, VenueType } from "../shared/types";
import { createDDbDocClient } from "../shared/db";

const ddbDocClient = createDDbDocClient();

export const handler: SNSHandler = async (event) => {
  console.log("Event ", JSON.stringify(event));
  // Q1 lambdaA is subscribed directly to the topic, so the SNS message only needs one parse (no SQS wrapper)
  // The message data gives id, title, capacity and ticketPrice; the message attributes give venue and event type.
  for (const record of event.Records) {
    const message: Event = JSON.parse(record.Sns.Message);
    const venueType =
      record.Sns.MessageAttributes.venue_type.Value.toString() as VenueType;
    const eventType =
      record.Sns.MessageAttributes.event_type.Value.toString() as EventType;

    // Q3 a sport event cannot be held in a theatre venue. throwing fails the invocation, so nothing is written to the table and
    // the lambda service sends the message to FailedEventsQ (onFailure destination).
    if (eventType === "Sport" && venueType === "Theatre") {
      throw new Error(
        `Invalid event ${message.id}: a Sport event cannot be held in a Theatre venue`
      );
    }

    const eventItem: DBEventItem = {
      id: message.id,
      title: message.title,
      capacity: message.capacity,
      ticketPrice: message.ticketPrice,
      venueType: venueType,
      eventType: eventType,
    };

    await ddbDocClient.send(
      new PutCommand({
        TableName: process.env.TABLE_NAME,
        Item: eventItem,
      })
    );
  }
};
