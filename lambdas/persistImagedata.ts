import { SQSHandler } from "aws-lambda";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient, PutCommand } from "@aws-sdk/lib-dynamodb";

const ddbDocClient = createDDbDocClient();

export const handler: SQSHandler = async (event) => {
  console.log("Event ", JSON.stringify(event));
  // Outer loop: one SQS message per iteration (this was missing)
  for (const record of event.Records) {
    const recordBody = JSON.parse(record.body);        // Parse SQS message
    const snsMessage = JSON.parse(recordBody.Message); // Parse SNS message
    if (snsMessage.Records) {
      // Inner loop: the new code from the DLQ step
      for (const s3Message of snsMessage.Records) {
        const s3e = s3Message.s3;
        const srcKey = decodeURIComponent(s3e.object.key.replace(/\+/g, " "));
        // Get the file extension, e.g. "jpeg"
        const typeMatch = srcKey.match(/\.([^.]*)$/);
        if (!typeMatch) {
          console.log("Could not determine the image type.");
          throw new Error("Could not determine the image type.");
        }
        const imageType = typeMatch[1].toLowerCase();
        if (imageType !== "jpeg" && imageType !== "jpg" && imageType !== "png") {
          // Throwing makes the message go back to the queue, and then to the DLQ
          throw new Error(`Unsupported image type: ${imageType}`);
        }
        await ddbDocClient.send(
          new PutCommand({
            TableName: process.env.TABLE_NAME,
            Item: { name: srcKey },
          })
        );
      }
    }
  }
};

function createDDbDocClient() {
  const ddbClient = new DynamoDBClient({ region: process.env.REGION });
  const marshallOptions = {
    convertEmptyValues: true,
    removeUndefinedValues: true,
    convertClassInstanceToMap: true,
  };
  const unmarshallOptions = { wrapNumbers: false };
  const translateConfig = { marshallOptions, unmarshallOptions };
  return DynamoDBDocumentClient.from(ddbClient, translateConfig);
}