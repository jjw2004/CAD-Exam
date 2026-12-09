import * as cdk from "aws-cdk-lib";
import * as lambdanode from "aws-cdk-lib/aws-lambda-nodejs";
import * as lambda from "aws-cdk-lib/aws-lambda";
import * as events from "aws-cdk-lib/aws-lambda-event-sources";
import * as destinations from "aws-cdk-lib/aws-lambda-destinations";
import * as sqs from "aws-cdk-lib/aws-sqs";
import * as sns from "aws-cdk-lib/aws-sns";
import * as subs from "aws-cdk-lib/aws-sns-subscriptions";
import * as dynamodb from "aws-cdk-lib/aws-dynamodb";
import { events as seedEvents } from "../seed/events";
import { generateBatch } from "../shared/util";
import * as custom from "aws-cdk-lib/custom-resources";
import { Construct } from "constructs";

export class TicketingStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // Tables

    const eventsTable = new dynamodb.Table(this, "EventsTable", {
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      partitionKey: { name: "id", type: dynamodb.AttributeType.STRING },
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      tableName: "Events",
    });

    const ordersTable = new dynamodb.Table(this, "OrdersTable", {
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      partitionKey: { name: "orderId", type: dynamodb.AttributeType.NUMBER },
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      tableName: "Orders",
    });

    new custom.AwsCustomResource(this, "eventsddbInitData", {
      onCreate: {
        service: "DynamoDB",
        action: "batchWriteItem",
        parameters: {
          RequestItems: {
            [eventsTable.tableName]: generateBatch(seedEvents),
          },
        },
        physicalResourceId: custom.PhysicalResourceId.of("eventsddbInitData"),
      },
      policy: custom.AwsCustomResourcePolicy.fromSdkCalls({
        resources: [eventsTable.tableArn],
      }),
    });

    // Integration infrastructure

    const ticketingTopic = new sns.Topic(this, "TicketingTopic", {
      displayName: "Ticketing topic",
    });

    const ordersQueue = new sqs.Queue(this, "OrdersQ", {
      receiveMessageWaitTime: cdk.Duration.seconds(10),
    });

    // Q3 queue for the faulty (Sport + Theatre) add-event messages
    const failedEventsQueue = new sqs.Queue(this, "FailedEventsQ", {
      receiveMessageWaitTime: cdk.Duration.seconds(10),
    });

    // Lambda functions

    const lambdaA = new lambdanode.NodejsFunction(this, "lambdaA", {
      runtime: lambda.Runtime.NODEJS_22_X,
      entry: `${__dirname}/../lambdas/lambdaA.ts`,
      timeout: cdk.Duration.seconds(15),
      memorySize: 128,
      retryAttempts: 0,

      // Q3 when lambdaA throws, the Lambda service sends the failed invocation to FailedEventsQ.
      onFailure: new destinations.SqsDestination(failedEventsQueue),
      environment: {
        TABLE_NAME: eventsTable.tableName,
        REGION: "eu-west-1",
      },
    });

    const lambdaB = new lambdanode.NodejsFunction(this, "lambdaB", {
      runtime: lambda.Runtime.NODEJS_22_X,
      entry: `${__dirname}/../lambdas/lambdaB.ts`,
      timeout: cdk.Duration.seconds(15),
      memorySize: 128,
      retryAttempts: 0,
      environment: {
        REGION: "eu-west-1",
      },
    });

    const lambdaC = new lambdanode.NodejsFunction(this, "lambdaC", {
      runtime: lambda.Runtime.NODEJS_22_X,
      entry: `${__dirname}/../lambdas/lambdaC.ts`,
      timeout: cdk.Duration.seconds(15),
      memorySize: 128,
      environment: {
        REGION: "eu-west-1",
      },
    });

    const lambdaD = new lambdanode.NodejsFunction(this, "lambdaD", {
      runtime: lambda.Runtime.NODEJS_22_X,
      entry: `${__dirname}/../lambdas/lambdaD.ts`,
      timeout: cdk.Duration.seconds(15),
      memorySize: 128,
      environment: {
        REGION: "eu-west-1",
      },
    });

    // Subscriptions

    // Q2 UPDATE only add-event messages whose event_type attribute is Concert, Comedy or Sport reach lambdaA. anything else is ignored by SNS
    // (lambdaA is not invoked). Order messages have no event_type attribute, so they are filtered out here too.
    ticketingTopic.addSubscription(
      new subs.LambdaSubscription(lambdaA, {
        filterPolicy: {
          event_type: sns.SubscriptionFilter.stringFilter({
            allowlist: ["Concert", "Comedy", "Sport"],
          }),
        },
      })
    );

    // Q4 only order messages go to OrdersQ. This is a body filter a message passes only if its body has an orderId property, so
    // add-event messages (id, title, etc) never reach lambdaC.
    ticketingTopic.addSubscription(
      new subs.SqsSubscription(ordersQueue, {
        filterPolicyWithMessageBody: {
          orderId: sns.FilterOrPolicy.filter(
            sns.SubscriptionFilter.existsFilter()
          ),
        },
      })
    );


    // Event sources

    // Q3 NEWFailedEventsQ goes to lambdaB
    const failedEventsEventSource = new events.SqsEventSource(failedEventsQueue, {
      batchSize: 5,
      maxBatchingWindow: cdk.Duration.seconds(10),
    });

    lambdaB.addEventSource(failedEventsEventSource);

    // Q4 NEW OrdersQ lambdaC. Orders are received in batches, which keeps the number of concurrent lambdaC instances (and cost) down when order volumes spike.
    const ordersEventSource = new events.SqsEventSource(ordersQueue, {
      batchSize: 5,
      maxBatchingWindow: cdk.Duration.seconds(5),
    });

    lambdaC.addEventSource(ordersEventSource);

    // Permissions

    // Q5 Part B Orders table stream lambdaD (the event source also gives lambdaD permission to read the stream)
    const ordersStreamEventSource = new events.DynamoEventSource(ordersTable, {
      startingPosition: lambda.StartingPosition.LATEST,
      batchSize: 5,
      retryAttempts: 2,
    });

    lambdaD.addEventSource(ordersStreamEventSource);

    eventsTable.grantReadWriteData(lambdaA);

    // Output

    new cdk.CfnOutput(this, "TicketingTopicArn", {
      value: ticketingTopic.topicArn,
    });
  }
}
