import { SQSHandler } from "aws-lambda";

// Q3 lambdaB processes the failed add-event messages in FailedEventsQ and
// logs them to CloudWatch (console.log output goes to its log group).
export const handler: SQSHandler = async (event) => {
  console.log("Event ", JSON.stringify(event));
  for (const record of event.Records) {
    const recordBody = JSON.parse(record.body); // Parse SQS message
    const snsEvent = recordBody.requestPayload; // Original SNS event
    for (const snsRecord of snsEvent.Records) {
      const message = JSON.parse(snsRecord.Sns.Message); // Parse SNS message
      const attributes = snsRecord.Sns.MessageAttributes;
      console.log("Failed event: ", JSON.stringify(message));
      console.log(
        "Venue type: ",
        attributes.venue_type.Value,
        " Event type: ",
        attributes.event_type.Value
      );
      console.log("Error: ", recordBody.responsePayload.errorMessage);
    }
  }
};
