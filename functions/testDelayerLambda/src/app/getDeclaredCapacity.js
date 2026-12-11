"use strict";
const { DynamoDBClient } = require("@aws-sdk/client-dynamodb");
const { DynamoDBDocumentClient, paginateQuery } = require("@aws-sdk/lib-dynamodb");
const { LambdaClient, InvokeCommand } = require("@aws-sdk/client-lambda");

const GSI_NAME = "tenderIdGeoKey-index";
const TENDER_API_LAMBDA_ARN = process.env.PAPERCHANNELTENDERAPI_LAMBDA_ARN;
const ddbClient = new DynamoDBClient({});
const docClient = DynamoDBDocumentClient.from(ddbClient);
const lambdaClient = new LambdaClient({});

/**
 * GET_DECLARED_CAPACITY operation
 * @param {Array<string>} params [paperDeliveryDriverCapacitiesTabelName, province, deliveryDate, product]
 */
async function getDeclaredCapacity(params = []) {
    const [paperDeliveryDriverCapacitiesTabelName, province, deliveryDate, product] = params;
    if (!paperDeliveryDriverCapacitiesTabelName || !province || !deliveryDate) {
        throw new Error("Parameters must be [paperDeliveryDriverCapacitiesTabelName, province, deliveryDate]");
    }

    const tenderId = await getActiveTender();
    if (!tenderId) {
        throw new Error("No active tender found");
    }
    const partitionKey = `${tenderId}~${province}`;

    const paginator = paginateQuery(
        { client: docClient },
        {
            TableName: paperDeliveryDriverCapacitiesTabelName,
            IndexName: GSI_NAME,
            KeyConditionExpression: "tenderIdGeoKey = :pk AND activationDateFrom < :deliveryDate",
            FilterExpression: "attribute_not_exists(activationDateTo) OR activationDateTo > :deliveryDate",
            ExpressionAttributeValues: {
                ":pk": partitionKey,
                ":deliveryDate": deliveryDate
            },
            Limit: 1000
        });

    const items = [];
    for await (const page of paginator) {
        items.push(...(page.Items || []));
    }

    const groupedByDriverAndProducts = {};

    for (const item of items) {
        // Se l'attributo products non è presente, la capacità si assume assegnata a tutti i prodotti
        const driverAndProducts = `${item.unifiedDeliveryDriver}~${item.products ? item.products.join('#') : 'ALL'}`;
        /*
           Il controllo rimane invariato nonostante gli eventuali duplicati di righe.
           [Caso activationDateFrom diversa]
               Ogni volta che trova un duplicato sovrascrive groupedByDriverAndProducts[driverAndProducts]
               con l'item considerato, prendendo in considerazione la sua capacita'.
           [Caso activationDateFrom uguale]
               Prende la capacità della prima occorrenza e skippa i duplicati.
        */
        if (!groupedByDriverAndProducts[driverAndProducts] || item.activationDateFrom > groupedByDriverAndProducts[driverAndProducts].activationDateFrom) {
            groupedByDriverAndProducts[driverAndProducts] = item;
        }
    }

    // Se product è valorizzato restituisco solamente il gruppo contenente il tipo prodotto passato in input
    // Altrimenti tutti gli N gruppi con 0 < N < 4
    return {
        items: (
            product?.trim()
                // Un item senza products è valido per qualunque prodotto richiesto
                ? Object.values(groupedByDriverAndProducts).filter((item) => !item.products || item.products.includes(product))
                : Object.values(groupedByDriverAndProducts)
        ).map((item) => ({
            ...item,
            pk: item.pk.substring(0, item.pk.lastIndexOf('~'))
        }))
    };
}

/**
 * Invoke TenderApiLambda to get tender information
 * @param {string} operation - The operation to perform (e.g., 'GET_TENDER_ACTIVE')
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

module.exports = { getDeclaredCapacity };