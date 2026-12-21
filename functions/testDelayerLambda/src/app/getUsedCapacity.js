"use strict";
const { DynamoDBClient } = require("@aws-sdk/client-dynamodb");
const { DynamoDBDocumentClient, QueryCommand} = require("@aws-sdk/lib-dynamodb");

const ddbClient = new DynamoDBClient({});
const docClient = DynamoDBDocumentClient.from(ddbClient);
const GSI_NAME = "unifiedDeliveryDriverGeoKeyBase-deliveryDate-index";

/**
 * GET_USED_CAPACITY operation
 * @param {Array<string>} params [unifiedDeliveryDriver, geoKey, deliveryDate]
 */
async function getUsedCapacity(params = []) {
    const [paperDeliveryDriverUsedCapacitiesTableName, unifiedDeliveryDriver, geoKey, deliveryDate, product] = params;
    if (!paperDeliveryDriverUsedCapacitiesTableName || !unifiedDeliveryDriver || !geoKey || !deliveryDate) {
        throw new Error("Parameters must be [paperDeliveryDriverUsedCapacitiesTableName, unifiedDeliveryDriver, geoKey, deliveryDate]");
    }
    const unifiedDeliveryDriverGeoKeyBase = `${unifiedDeliveryDriver}~${geoKey}`;

    const command = new QueryCommand({
        TableName: paperDeliveryDriverUsedCapacitiesTableName,
        IndexName: GSI_NAME,
        KeyConditionExpression: "deliveryDate = :deliveryDate AND unifiedDeliveryDriverGeoKeyBase = :unifiedDeliveryDriverGeoKeyBase",
        ExpressionAttributeValues: {
            ":unifiedDeliveryDriverGeoKeyBase": unifiedDeliveryDriverGeoKeyBase,
            ":deliveryDate": deliveryDate,
        },
        Limit: 10,
    });
    const { Items } = await docClient.send(command);


    return {
        items: product?.trim()
            ? Items.filter(item => item.products.includes(product))
            : Items
    };
}

module.exports = { getUsedCapacity };