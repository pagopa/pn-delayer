"use strict";
const { S3Client, GetObjectCommand } = require("@aws-sdk/client-s3");
const { DynamoDBClient } = require("@aws-sdk/client-dynamodb");
const { LambdaClient, InvokeCommand } = require("@aws-sdk/client-lambda");
const {
    DynamoDBDocumentClient,
    BatchWriteCommand
} = require("@aws-sdk/lib-dynamodb");
const csv = require("csv-parser");
const { Readable } = require("stream");

const s3Client = new S3Client({});
const ddbClient = new DynamoDBClient({});
const docClient = DynamoDBDocumentClient.from(ddbClient, {
                    marshallOptions: {
                      removeUndefinedValues: true,
                      convertEmptyValues: true
                    }
                  });
const lambdaClient = new LambdaClient({});

const TENDER_API_LAMBDA_ARN = process.env.PAPERCHANNELTENDERAPI_LAMBDA_ARN;
const acceptedProducts = ["890","AR","RS"];
/**
 * INSERT_MOCK_CAPACITIES operation: downloads the CSV and writes rows to DynamoDB.
 * @param {Array<string>} params [fileName]
 * @returns {Promise<{message:string, processed:number}>}
 */
exports.insertMockCapacities = async (params = []) => {
    const BUCKET_NAME = process.env.BUCKET_NAME;
    let [paperDeliveryDriverCapacitiesTableName, fileName] = params;
    if (!paperDeliveryDriverCapacitiesTableName || !fileName) {
        throw new Error("Required parameter must be [paperDeliveryDriverCapacitiesTableName, fileName]");
    }

    if (!BUCKET_NAME) {
        throw new Error(
            "Environment variable BUCKET_NAME must be defined"
        );
    }

    const tenderId = await getActiveTender();
    if (!tenderId) {
        throw new Error("Unable to retrieve active tenderId");
    }

    const { Body } = await s3Client.send(
        new GetObjectCommand({ Bucket: BUCKET_NAME, Key: fileName })
    );

    // Ensure we have a Node.js Readable stream
    const stream = Body instanceof Readable ? Body : Readable.from(Body);

    let processedRows = 0;
    const itemsBuffer = [];
    // Data di default usata quando activationDateFrom è assente: unica per esecuzione
    const defaultActivationDateFrom = new Date().toISOString();

    for await (const record of stream.pipe(csv({ separator: ";" }))) {
        const driverCapacity = buildDriverCapacityRecord(record, tenderId, defaultActivationDateFrom);
        processedRows += driverCapacity.length;
        itemsBuffer.push(...driverCapacity);
    }
    if (itemsBuffer.length) {
        const uniqueItems = [...(new Set(itemsBuffer))];

        const duplicated = uniqueItems.find((item, index) => uniqueItems.findIndex(i => i.pk === item.pk && i.activationDateFrom === item.activationDateFrom) !== index);
        if (duplicated)
            throw new Error('Duplicated key');

        await batchWriteItems(paperDeliveryDriverCapacitiesTableName, uniqueItems);
    }

    console.log("Processed dynamoDB row:", processedRows);
    return { message: "CSV imported successfully", processed: processedRows };
 }


/**
 * Utility that performs BatchWriteCommands (max 25 items each) and retries unprocessed items.
 * @param {Array<Object>} items
 */
async function batchWriteItems(paperDeliveryDriverCapacitiesTableName, items) {
    const pending = [...items];
    while (pending.length) {
        const chunk = pending.splice(0, 25);
        const command = new BatchWriteCommand({
            RequestItems: {
                [paperDeliveryDriverCapacitiesTableName]: chunk.map((Item) => ({
                    PutRequest: { Item }
                }))
            }
        });
        const response = await docClient.send(command);
        const unprocessed = response.UnprocessedItems?.[paperDeliveryDriverCapacitiesTableName]?.map(
            (r) => r.PutRequest.Item
        ) || [];
        if (unprocessed.length) {
            pending.unshift(...unprocessed);
            // simple backoff
            await new Promise((r) => setTimeout(r, 200));
        }
    }
}

/**
 * Builds a driver capacity record from CSV row
 * @param {Object} record - CSV row object
 * @param {string} tenderId - Active tender ID
 * @param {string} defaultActivationDateFrom - Value used when activationDateFrom is empty
 * @returns {Array<Object>} DynamoDB items
 * @throws {Error} If required fields are missing or empty
 */
function buildDriverCapacityRecord(record, tenderId, defaultActivationDateFrom) {
    if (!record.unifiedDeliveryDriver || record.unifiedDeliveryDriver.trim() === '') {
        throw new Error('Field unifiedDeliveryDriver is required and cannot be empty');
    }
    if (!record.geoKey || record.geoKey.trim() === '') {
        throw new Error('Field geoKey is required and cannot be empty');
    }
    if (!record.capacity || record.capacity.trim() === '') {
        throw new Error('Field capacity is required and cannot be empty');
    }
    if (!record.products || record.products.trim() === ''){
        throw new Error('Field products is empty');
    }

    // I prodotti devono essere tutti validi; vengono normalizzati (trim, deduplica, ordine lessicografico)
    const rowProducts = record.products.split(",").map(product => product.trim());
    if(!rowProducts.every(product => acceptedProducts.includes(product)))
        throw new Error('Field products contains a non valid product');
    const finalProducts = [...new Set(rowProducts)].sort();

    const mappedRecords = [];
    finalProducts.map(product => {
        const mappedRecord = {
            pk: `${tenderId}~${record.unifiedDeliveryDriver}~${record.geoKey}~${product}`,
            activationDateFrom: record.activationDateFrom === ''
                ? defaultActivationDateFrom
                : record.activationDateFrom,
            activationDateTo: record.activationDateTo === '' ? undefined : record.activationDateTo,
            capacity: parseInt(record.capacity, 10),
            createdAt: new Date().toISOString(),
            geoKey: record.geoKey,
            peakCapacity: parseInt(record.peakCapacity, 10),
            products: [...finalProducts],
            tenderId: tenderId,
            tenderIdGeoKey: `${tenderId}~${record.geoKey}`,
            unifiedDeliveryDriver: record.unifiedDeliveryDriver
        };
        mappedRecords.push(mappedRecord);
    })

    return mappedRecords;
}

/**
 * Invoke TenderApiLambda to get tender information
 * @returns {Promise<string>} Active tender ID
 */
async function getActiveTender() {
    const command = new InvokeCommand({
        FunctionName: TENDER_API_LAMBDA_ARN,
        InvocationType: "RequestResponse",
        Payload: JSON.stringify({
            operation: "GET_TENDER_ACTIVE"
        })
    });

    const response = await lambdaClient.send(command);
    const responsePayload = JSON.parse(Buffer.from(response.Payload).toString());

    return responsePayload.body.tenderId;
}