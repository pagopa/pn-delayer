# TestDelayerLambda

Lambda (Node 20) utile per eseguire test automatici sull'algoritmo di pianificazione.

La lambda utilizza un dispatcher per supportare più tipi di operazioni utili per il testing.

## Operazioni disponibili

| Nome                          | Descrizione                                                                                                                                                          | Parametri (`event.parameters`)                                                                                                                                                                                                   |
|-------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **IMPORT_DATA**               | Importa un CSV da S3 nella tabella `pn-DelayerPaperDelivery` tramite scritture `BatchWrite`.                                                                         | `["delayerPaperDeliveryTableName", "paperDeliveryCountersTableName", "senderLimitTableName", "usedSenderLimitTableName", "filename", "deliveryWeek"]` deliveryWeek opzionale                                                     |
| **DELETE_DATA**               | Cancella i dati generati dal test dalle tabelle dynamo interessate partendo da un CSV presebte su S3 tramite cancellazioni `BatchWrite`.                             | `["delayerPaperDeliveryTableName","deliveryDriverUsedCapacityTableName", "usedSenderLimitTableName", "paperDeliveryCountersTableName","filename", "]` filename opzionale                                                         |
| **DELETE_MOCK_TABLES**        | Cancella e ricrea le sole tabelle mock `pn-*` del Simulatore, evitando cancellazioni record-level.                                                                   | `[]`                                                                                                                                                                                                                             |
| **GET_USED_CAPACITY**         | Legge la capacità utilizzata per la combinazione `unifiedDeliveryDriver~geoKey` alla `deliveryDate` indicata, dalla tabella `pn-PaperDeliveryDriverUsedCapacities`.  | `[ "paperDeliveryDriverUsedCapacitiesTableName", unifiedDeliveryDriver", "geoKey", "deliveryDate (ISO‑8601 UTC)", "product"]` product opzionale                                                                                  |
| **GET_BY_REQUEST_ID**         | Restituisce **tutte** le righe aventi lo stesso `requestId` interrogando la GSI **`requestId-CreatedAt-index`** della tabella `pn-DelayerPaperDelivery`.             | `[ requestId ]`                                                                                                                                                                                                                  |
| **RUN_ALGORITHM**             | Avvia la Step Function BatchWorkflowStateMachine passandole i parametri statici per i nomi delle tabelle.                                                            | `["delayerPaperDeliveryTableName","deliveryDriverCapacityTabelName","deliveryDriverUsedCapacityTableName", "senderLimitTableName","usedSenderLimitTableName", "paperDeliveryCountersTableName","printCapacity", "deliveryWeek"]` |
| **DELAYER_TO_PAPER_CHANNEL**  | Avvia la Step Function DelayerToPaperChannelStateMachine passandole i parametri statici per i nomi delle tabelle.                                                    | `["delayerPaperDeliveryTableName","paperDeliveryCountersTableName"]`                                                                                                                                                             |
| **GET_STATUS_EXECUTION**      | Restituisce lo stato di una specifica esecuzione di una Step Function                                                                                                | `["executionArn"]`                                                                                                                                                                                                               |
| **GET_PAPER_DELIVERY**        | Restituisce le spedizioni data `deliveryDate` e `workFlowStep`.                                                                                                      | `["delayerPaperDeliveryTableName", "deliveryDate", "workFlowStep", "lastEvaluatedKey"]`  lastEvaluatedKey opzionale                                                                                                              |
| **GET_SENDER_LIMIT**          | Restituisce le stime dichiarate dai mittenti. Se `pk` è presente esegue una get puntuale, altrimenti filtra per settimana di spedizione e provincia tramite GSI.     | `{ "table": "pn-PaperDeliverySenderLimit", "deliveryDate": "yyyy-MM-dd", "province"?, "lastEvaluatedKey"?, "pk"? }`                                                                                                              |
| **GET_PRESIGNED_URL**         | Restituisce un URL presigned per l'upload o il download dei CSV delle spedizioni o delle capacità dichiarate dai recapitisti                                         | `{ "fileName", "checksumSha256B64"?, "presignedUrlType"? }`                                                                                                                                                                      |
| **GET_DECLARED_CAPACITY**     | Legge la capacità dichiarata di un driver per una specifica data ed area geografica.                                                                                 | `["deliveryDriverCapacityTabelName", province", "deliveryDate", "product"]` product opzionale                                                                                                                                                     |
| **INSERT_MOCK_CAPACITIES**    | Importa un CSV da S3 nella tabella `pn-PaperDeliveryDriverCapacitiesMock`.                                                                                           | `["deliveryDriverCapacityTableName","filename"]`                                                                                                                                                                                 |
| **GET_COUNTERS**              | Restituisce l'entità del contatore per la verifica della capacità di stampa settimanale.                                                                             | `{table":"pn-PaperDeliveryCounters", "counterType": "one of PRINT, SUM_ESTIMATES, EXCLUDE", "deliveryDate": "yyyy-mm-dd", "province"?, "productType"?, "lastEvaluatedKey"?}`                                                     |
| **INSERT_MOCK_SENDER_LIMITS** | Legge un file zip da S3 e avvia il flusso di caricamento commesse .                                                                                                  | `["zipFilename"]`                                                                                                                                                                                                                |
| **GET_RESIDUAL_PAPERS**       | Esegue una query Athena per ottenere le spedizioni spostate alla settimana successiva, salva il CSV risultante su S3 e restituisce un URL presigned per il download. | `["delayerPaperDeliveryJsonView", "deliveryDate", "executionDate"]` executionDate opzionale se diverso da deliveryDate                                                                                                           |

### Esempi di payload

*IMPORT_DATA*

```json
{
  "operationType": "IMPORT_DATA",
  "parameters": ["pn-DelayerPaperDelivery", "pn-PaperDeliveryCounters", "pn-PaperDeliverySenderLimit", "pn-PaperDeliveryUsedSenderLimit", "example.csv", "2025-10-03"]
}
```

#### CAMPI DEL CSV
| Nome                   | Descrizione                                                                                                                             |
|------------------------|-----------------------------------------------------------------------------------------------------------------------------------------|
| **requestId**          | Identificativo spedizione nel formato PREPARE_ANALOG_DOMICILE.IUN_<iun>.RECINDEX_<index>.ATTEMPT_<attempt>.                             | 
| **notificationSentAt** | Data deposito notifica in formato ISO 8601 con fuso orario UTC. Esempio 2025-01-01T00:00:00Z.                                           |
| **prepareRequestDate** | Data deposito notifica in formato ISO 8601 con fuso orario UTC. Esempio 2025-01-01T00:00:00Z.                                           |
| **productType**        | Prodotto postale (AR, 890, RS).                                                                                                         |
| **senderPaId**         | Identificativo mittente della notifica.                                                                                                 |
| **province**           | Sigla ufficiale a due cifre della provincia della spedizione. Esempio: NA.                                                              |
| **cap**                | Cap della spedizione.                                                                                                                   |
| **attempt**            | Intero che indica il numero di tentativo della spedizione (0=primo, 1=secondo).                                                         |
| **iun**                | Identificativo della notifica.                                                                                                          |
| **communicationType**  | Tipologia di comunicazione: LEGAL o INFORMAL. se vuoto == LEGAL. se la colonna non è presente tutte le spedizioni saranno di tipo LEGAL |


*DELETE_DATA*

```json
{
  "operationType": "DELETE_DATA",
  "parameters": ["pn-DelayerPaperDelivery","pn-PaperDeliveryDriverUsedCapacities",
    "pn-PaperDeliveryUsedSenderLimit", "pn-PaperDeliveryCounters","example.csv"]
}
```

`DELETE_DATA` resta l'operazione dedicata agli scenari QA: elimina record specifici letti dal CSV e non viene usata per la pulizia massiva del Simulatore.

*DELETE_MOCK_TABLES*

```json
{
  "operationType": "DELETE_MOCK_TABLES",
  "parameters": []
}
```

La Lambda elimina, attende la rimozione e ricrea esclusivamente queste tabelle mock:

| Tabella                                    | Chiavi e indici ricreati                                                   |
|--------------------------------------------|----------------------------------------------------------------------------|
| `pn-DelayerPaperDeliveryMock`              | `pk`/`sk`, GSI `requestId-CreatedAt-index`, stream `NEW_IMAGE`             |
| `pn-PaperDeliveryCountersMock`             | `pk`/`sk`                                                                  |
| `pn-PaperDeliveryDriverCapacitiesMock`     | `pk`/`activationDateFrom`, GSI `tenderIdGeoKey-index`                      |
| `pn-PaperDeliveryDriverUsedCapacitiesMock` | `unifiedDeliveryDriverGeokey`/`deliveryDate`, GSI `deliveryDate-index`     |
| `pn-PaperDeliverySenderLimitMock`          | `pk`/`deliveryDate`, GSI `deliveryDateProvince-index`, GSI `fileKey-index` |
| `pn-PaperDeliveryUsedSenderLimitMock`      | `pk`/`deliveryDate`, GSI `deliveryDate-province-index`                     |

Le definizioni usate per le `CreateTable` sono mantenute in `src/app/mockTableDefinitions.json`.

#### CAMPI DEL CSV
| Nome                   | Descrizione                                                                                                 |
|------------------------|-------------------------------------------------------------------------------------------------------------|
| **requestId**          | Identificativo spedizione nel formato PREPARE_ANALOG_DOMICILE.IUN_<iun>.RECINDEX_<index>.ATTEMPT_<attempt>. | 
| **notificationSentAt** | Data deposito notifica in formato ISO 8601 con fuso orario UTC. Esempio 2025-01-01T00:00:00Z.               |
| **prepareRequestDate** | Data deposito notifica in formato ISO 8601 con fuso orario UTC. Esempio 2025-01-01T00:00:00Z.               |
| **productType**        | Prodotto postale (AR, 890, RS).                                                                             |
| **senderPaId**         | Identificativo mittente della notifica.                                                                     |
| **province**           | Sigla ufficiale a due cifre della provincia della spedizione. Esempio: NA.                                  |
| **cap**                | Cap della spedizione.                                                                                       |
| **attempt**            | Intero che indica il numero di tentativo della spedizione (0=primo, 1=secondo).                             |
| **iun**                | Identificativo della notifica.                                                                              |



*GET_USED_CAPACITY*

```json
{
  "operationType": "GET_USED_CAPACITY",
  "parameters": ["pn-PaperDeliveryDriverUsedCapacities", "Sailpost", "87100", "2025-06-30T00:00:00Z"]
}
```
```json
{
  "operationType": "GET_USED_CAPACITY",
  "parameters": ["pn-PaperDeliveryDriverUsedCapacities", "Sailpost", "87100", "2025-06-30T00:00:00Z", "AR"]
}
```

*GET_SENDER_LIMIT*

- Caso standard 

```json
{
  "operationType": "GET_SENDER_LIMIT",
  "parameters": {
    "table": "pn-PaperDeliverySenderLimit",
    "deliveryDate": "2025-06-30",
    "province": "RM"
  }
}
```
- Con lastEvaluatedKey
```json
{
  "operationType": "GET_SENDER_LIMIT",
  "parameters": {
    "table": "pn-PaperDeliverySenderLimit",
    "deliveryDate": "2025-06-30",
    "province": "RM",
    "lastEvaluatedKey": "<lek>"
  }
}
```
- Con pk
```json
{
  "operationType": "GET_SENDER_LIMIT",
  "parameters": {
    "table": "pn-PaperDeliverySenderLimit",
    "deliveryDate": "2025-06-30",
    "pk": "paId~productType~province"
  }
}
```

*GET_USED_SENDER_LIMIT*

- Caso standard

```json
{
  "operationType": "GET_USED_SENDER_LIMIT",
  "parameters": {
    "deliveryDate": "2025-06-30",
    "province": "RM",
    "table": "pn-PaperDeliveryUsedSenderLimit"
  }
}
```
- Con lastEvaluatedKey
```json
{
  "operationType": "GET_USED_SENDER_LIMIT",
  "parameters": {
    "deliveryDate": "2025-06-30",
    "province": "RM",
    "lastEvaluatedKey": "<lek>",
    "table":  "pn-PaperDeliveryUsedSenderLimit"
  }
}
```
- Con pk
```json
{
  "operationType": "GET_USED_SENDER_LIMIT",
  "parameters": {
    "deliveryDate": "2025-06-30",
    "pk": "paId~productType~province",
    "table":  "pn-PaperDeliveryUsedSenderLimit"
  }
}
```

*GET_BY_REQUEST_ID*
```json
{
  "operationType": "GET_BY_REQUEST_ID",
  "parameters": ["PREPARE_ANALOG_DOMICILE.IUN_ADTA-XNPA-UXVL-202506-M-1.RECINDEX_0.ATTEMPT_0"]
}
```
> Se viene passato `pk`, il parametro `province` non è necessario e l'operazione esegue una `GetItem` sulla chiave `{ pk, deliveryDate }`. 
> In caso contrario, esegue una `Query` sulla GSI `deliveryDateProvince-index` filtrando per `deliveryDate` e `province` (se presente) e paginando con `lastEvaluatedKey` (se presente).

*GET_STATUS_EXECUTION*
```json
{
  "operationType": "GET_STATUS_EXECUTION",
  "parameters": ["executionArn"]
}
```

*GET_PAPER_DELIVERY*
```json
{
  "operationType": "GET_PAPER_DELIVERY",
  "parameters": ["pn-DelayerPaperDelivery", "2025-07-07", "EVALUATE_SENDER_LIMIT"]
}
```

*GET_DECLARED_CAPACITY*
```json
{
  "operationType": "GET_DECLARED_CAPACITY",
  "parameters": ["pn-PaperDeliveryDriverCapacities","province", "deliveryDate"]
}
```
```json
{
  "operationType": "GET_DECLARED_CAPACITY",
  "parameters": ["pn-PaperDeliveryDriverCapacities","province", "deliveryDate", "product"]
}
```

*RUN_ALGORITHM*
```json
{
  "operationType": "RUN_ALGORITHM",
  "parameters": ["pn-DelayerPaperDelivery","pn-PaperDeliveryDriverCapacities", "pn-PaperDeliveryDriverUsedCapacities", 
    "pn-PaperDeliverySenderLimit","pn-PaperDeliveryUsedSenderLimit", "pn-PaperDeliveryCounters","180000", "2025-10-06"]
}
```

#### Parametri in input di RUN_ALGORITHM
| Nome                                      | Descrizione                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | Tabella valorizzata da                                          | 
|-------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------| 
| **paperDeliveryTableName**                | Indica il nome della [tabella](https://pagopa.atlassian.net/wiki/spaces/PN/pages/1783628166/SRS+Picchi+di+recapito+microservizio+ritardatore+-+Fase+2#Tabella-pn-DelayerPaperDelivery) contenente il workflow delle richieste di spedizioni mock.                                                                                                                                                                                                                                                                                                                                                                    | operaz. IMPORT_DATA                                             |
| **deliveryDriverCapacitiesTableName**     | Indica il nome della [tabella](https://pagopa.atlassian.net/wiki/spaces/PN/pages/1624571910/SRS+Picchi+di+recapito+microservizio+ritardatore+-+Fase+1#Tabella-pn-PaperDeliveryDriverCapacities) su cui leggere le capacità dei recapitisti.                                                                                                                                                                                                                                                                                                                                                                          | import CSV delle capacità                                       | 
| **deliveryDriverUsedCapacitiesTableName** | Indica il nome della [tabella](https://pagopa.atlassian.net/wiki/spaces/PN/pages/1783628166/SRS+Picchi+di+recapito+microservizio+ritardatore+-+Fase+2#Tabella-pn-PaperDeliveryDriverUsedCapacities) su cui vengono contate le spedizioni per ogni coppia recapitista-provincia e recapitista-CAP.                                                                                                                                                                                                                                                                                                                    | alg. di pianificazione                                          |
| **senderLimitTableName**                  | Indica il nome della [tabella](https://pagopa.atlassian.net/wiki/spaces/PN/pages/1783628166/SRS+Picchi+di+recapito+microservizio+ritardatore+-+Fase+2#Tabella-pn-PaperDeliverySenderLimit) su cui leggere le stime dei mittenti.                                                                                                                                                                                                                                                                                                                                                                                     | TODO                                                            |
| **senderUsedLimitTableName**              | Indica il nome della [tabella](https://pagopa.atlassian.net/wiki/spaces/PN/pages/1783628166/SRS+Picchi+di+recapito+microservizio+ritardatore+-+Fase+2#Tabella-pn-PaperDeliveriesSenderUsedLimit) su cui l’algoritmo tiene il conteggio delle spedizioni che hanno superato il check del limite del mittente per la tripletta PaId~ProductType~Province.                                                                                                                                                                                                                                                              | alg. di pianificazione                                          |
| **countersTableName**                     | Indica il nome della [tabella](https://pagopa.atlassian.net/wiki/spaces/PN/pages/1783628166/SRS+Picchi+di+recapito+microservizio+ritardatore+-+Fase+2#Tabella-pn-PaperDeliveriesCounter) su cui l’algoritmo: 1. salve le coppie Province~UnifiedDeliveryDriver (prefisso chiave EXCEED~) per le quali esistono delle eccedenze. 2. legge il numero di spedizioni che devono essere escluse dal check dei limiti del mittente per la coppa ProductType~Province (prefisso chiave EXCLUDE~). L’algoritmo si aspetta che la tabella sia già  - eventualmente - valorizzata per il caso 2 (righe con prefisso EXCLUDE~.. | operaz. IMPORT_DATA per quanto riguarda RS e secondo tentativi. |
| **printCapacity**                         | Intero che indica il numero di capacità di stampa giornaliera.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | ---                                                             |
| **deliveryWeek**                          | Settimana di spedizione nel formato yyyy-MM-dd                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | ---                                                             |


*DELAYER_TO_PAPER_CHANNEL*
```json
{
  "operationType": "DELAYER_TO_PAPER_CHANNEL",
  "parameters": ["pn-DelayerPaperDelivery","pn-PaperDeliveryCounters"]
}
```
#### Parametri in input di DELAYER_TO_PAPER_CHANNEL
| Nome                                      | Descrizione                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | Tabella valorizzata da                                          | 
|-------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------| 
| **paperDeliveryTableName**                | Indica il nome della [tabella](https://pagopa.atlassian.net/wiki/spaces/PN/pages/1783628166/SRS+Picchi+di+recapito+microservizio+ritardatore+-+Fase+2#Tabella-pn-DelayerPaperDelivery) contenente il workflow delle richieste di spedizioni mock.                                                                                                                                                                                                                                                                                                                                                                    | operaz. IMPORT_DATA                                             |
| **countersTableName**                     | Indica il nome della [tabella](https://pagopa.atlassian.net/wiki/spaces/PN/pages/1783628166/SRS+Picchi+di+recapito+microservizio+ritardatore+-+Fase+2#Tabella-pn-PaperDeliveriesCounter) su cui l’algoritmo: 1. salve le coppie Province~UnifiedDeliveryDriver (prefisso chiave EXCEED~) per le quali esistono delle eccedenze. 2. legge il numero di spedizioni che devono essere escluse dal check dei limiti del mittente per la coppa ProductType~Province (prefisso chiave EXCLUDE~). L’algoritmo si aspetta che la tabella sia già  - eventualmente - valorizzata per il caso 2 (righe con prefisso EXCLUDE~.. | operaz. IMPORT_DATA per quanto riguarda RS e secondo tentativi. |
| **deliveryDateDayOfWeek**                 | Intero che indica il giorno della settimana su cui l'algoritmo di pianificazione deve partire (default = 1, cioè lunedì).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | ---                                                             |

*GET_PRESIGNED_URL*

- UPLOAD
```json
{
  "operationType": "GET_PRESIGNED_URL",
  "parameters": {
    "fileName": "example.csv",
    "checksumSha256B64": "abcd1234efgh5678ijkl9012mnop3456",
    "presignedUrlType": "UPLOAD"
  }
}
```

- DOWNLOAD
```json
{
  "operationType": "GET_PRESIGNED_URL",
  "parameters": {
    "fileName": "example.csv",
    "presignedUrlType": "DOWNLOAD"
  }
}
```

*GET_COUNTERS*

PRINT counterType
```json
{
  "operationType": "GET_COUNTERS",
  "parameters": {
    "table":"pn-PaperDeliveryCounters",
    "counterType": "PRINT",
    "deliveryDate": "yyyy-mm-dd"
  }
}
```

EXCLUDE counterType
```json
{
  "operationType": "GET_COUNTERS",
  "parameters": {
    "table":"pn-PaperDeliveryCounters",
    "counterType": "EXCLUDE",
    "deliveryDate": "yyyy-mm-dd",
    "province": "province",
    "productType": "productType",
    "lastEvaluatedKey": "LeK"
  }
}
```

SUM_ESTIMATES counterType
```json
{
  "operationType": "GET_COUNTERS",
  "parameters": {
    "table":"pn-PaperDeliveryCounters",
    "counterType": "SUM_ESTIMATES",
    "deliveryDate": "yyyy-mm-dd",
    "province": "province",
    "productType": "productType",
    "lastEvaluatedKey": "LeK"
  }
}
```

SENDER_PRIORITY counterType
```json
{
    "operationType": "GET_COUNTERS",
    "parameters": {
        "table":"pn-PaperDeliveryCounters",
        "counterType": "SENDER_PRIORITY",
        "deliveryDate": "yyyy-mm-dd",
        "paId": "<senderPaId>"
    }
}
```

*GET_RESIDUAL_PAPERS*
```json
{
  "operationType": "GET_RESIDUAL_PAPERS",
  "parameters": ["pn_delayer_paper_delivery_json_view","2026-03-24", "2026-04-03"]
}
```

*INSERT_MOCK_SENDER_LIMITS*
```json
{
  "operationType": "INSERT_MOCK_SENDER_LIMITS",
  "parameters": ["modulo_commessa_giugno.zip"]
}
```

### Output GET_DECLARED_CAPACITY

* Items trovati → 
  ```json
  {
    "items":[{
      "unifiedDeliveryDriverGeokey": "Sailpost~87100",
      "deliveryDate": "2025-06-30T00:00:00Z",
      "geoKey": "87100",
      "unifiedDeliveryDriver": "Sailpost",
      "usedCapacity": 572,
      "capacity": 1000
    }]
  }
  ```
* Item not trovati → `{ "items": [] }`
* 
*INSERT_MOCK_CAPACITIES*
```json
{
  "operationType": "INSERT_MOCK_CAPACITIES",
  "parameters": ["pn-PaperDeliveryDriverCapacitiesMock","example.csv"]
}
```

### Output GET_USED_CAPACITY

* Items trovati → oggetto completo, ad esempio:
  ```json
  { 
    "items": [{
      "unifiedDeliveryDriverGeokey": "Sailpost~87100",
      "deliveryDate": "2025-06-30T00:00:00Z",
      "geoKey": "87100",
      "unifiedDeliveryDriver": "Sailpost",
      "usedCapacity": 572,
      "capacity": 1000
    }]
  }
  ```
* Item assente → `{ "message": "Item not found" }`

### Output GET_SENDER_LIMIT

* Items trovati → array di oggetti, ad esempio:
  ```json
  {
    "items":[
      {
        "pk": "abc14d59-1e1f-4ghi-lf3m-n46161o0pq95~AR~RM",
        "deliveryDate": "2025-09-29",
        "weeklyEstimate": 100,
        "monthlyEstimate": 400,
        "originalEstimate": 500,
        "paId": "abc14d59-1e1f-4ghi-lf3m-n46161o0pq95",
        "productType": "AR",
        "province": "RM"
      }
    ],
    "lastEvaluatedKey": {}
  }
  ```

* Item assente → 
```json
 { "items": [] }
```

### Output GET_USED_SENDER_LIMIT

* Items trovati → array di oggetti, ad esempio:
  ```json
  {
    "items":[
      {
        "pk": "abc14d59-1e1f-4ghi-lf3m-n46161o0pq95~AR~RM",
        "deliveryDate": "2025-09-29",
        "numberOfShipment": 396,
        "paId": "abc14d59-1e1f-4ghi-lf3m-n46161o0pq95",
        "productType": "AR",
        "province": "RM",
        "senderLimit": 2573
      }
    ],
    "lastEvaluatedKey": {}
  }
  ```

* Item assente →
```json
 { "items": [] }
```

### Output GET_BY_REQUEST_ID
Se trovate, viene restituito un array di oggetti (tutte le righe con quel requestId); se non ci sono risultati l’array è vuoto ([]).

Un esempio di risposta è il seguente:
```json
[
  {
    "pk": "2025-07-07~EVALUATE_SENDER_LIMIT",
    "sk": "NA~2025-07-07~PREPARE_ANALOG_DOMICILE.IUN_ADTA-XNPA-UXVL-202506-M-1.RECINDEX_0.ATTEMPT_0",
    "attempt": "0",
    "cap": "80124",
    "createdAt": "2025-01-01T00:00:00Z",
    "deliveryDate": "1970-01-05T00:00:00Z",
    "iun": "ADTA-XNPA-UXVL-202506-M-1",
    "notificationSentAt": "2025-01-01T00:00:00Z",
    "prepareRequestDate": "2025-01-01T00:00:00Z",
    "priority": "",
    "productType": "AR",
    "province": "NA",
    "recipientId": "",
    "requestId": "PREPARE_ANALOG_DOMICILE.IUN_ADTA-XNPA-UXVL-202506-M-1.RECINDEX_0.ATTEMPT_0",
    "senderPaId": "idMittente1",
    "tenderId": "",
    "unifiedDeliveryDriver": ""
  }
]
```

### Output GET_PAPER_DELIVERY

* Items presenti →
  ```json
  {
    "items":[{
      "iun": "AUTJ-PUKM-KDAJ-250017-T-1",
      "notificationSentAt": "2025-07-01T00:17:00Z",
      "workflowStep": "EVALUATE_PRINT_CAPACITY",
      "priority": 1,
      "tenderId": "20250319",
      "attempt": 0,
      "createdAt": "2025-09-10T17:05:48.240305919Z",
      "senderPaId": "rankingRS_2nd",
      "cap": "CAP5",
      "province": "P2",
      "requestId": "tcRanking_RS_2nd_1",
      "sk": "1~2025-07-01T00:17:05Z~tcRanking_RS_2nd_1",
      "pk": "2025-09-08~EVALUATE_PRINT_CAPACITY",
      "prepareRequestDate": "2025-07-01T00:17:04Z",
      "productType": "RS",
      "unifiedDeliveryDriver": "driverRankingRS_2nd"
    }],
  "lastEvaluatedKey":{}
  }
  ```
* Items assente →
  ```json
  { "items": [] }
  ```

### Output GET_PRESIGNED_URL
- UPLOAD
  ```json
  {
    "uploadUrl": "",
    "key" :  "<fileName>",
    "requiredHeaders": {
      "Content-Type": "text/csv",
      "x-amz-checksum-sha256": "abcd1234efgh5678ijkl9012mnop3456"
    },
   "expiresIn": 300
  }
  ```
- DOWNLOAD
  ```json
  {
    "downloadUrl": "",
    "key" :  "<fileName>",
    "expiresIn": 300
  }
  ```

### Output GET_STATUS_EXECUTION
Viene restituito un oggetto con i dettagli dell’esecuzione della Step Function.

Un esempio di risposta è il seguente:
```json
{
  "executionArn": "arn:aws:states:<REGIONE>:<ACCOUNT_ID>:execution:<NOME_STATE_MACHINE>:<NOME_ESECUZIONE>",
  "status": "FAILED",
  "startDate": "2025-09-24T08:27:46.279Z",
  "stopDate": "2025-09-24T08:32:10.123Z",
  "error": "Process exited with error code 1",
  "cause": "Unexpected input format"
}
```

### Output GET_COUNTERS

PRINT CounterType
* Items presenti →
```json
{
  "pk": "PRINT",
  "sk": "2026-04-06",
  "dailyExecutionCounter": 0,
  "dailyExecutionNumber": 17,
  "dailyPrintCapacity": 180000,
  "lastEvaluatedKeyNextWeek": {},
  "lastEvaluatedKeyPhase2": {},
  "numberOfShipments": 10,
  "sentToNextWeek": 0,
  "sentToPhaseTwo": 0,
  "ttl": 1778309789098,
  "weeklyPrintCapacity": 1260000,
  "stopSendToPhaseTwo": false
}
 ```

EXCLUDE CounterType
* Items presenti →
```json
{
  "pk": "2026-04-06",
  "sk": "EXCLUDE~P1~890",
  "numberOfShipments": 1,
  "ttl": 1776926697
}
 ```

SUM_ESTIMATES CounterType
* Items presenti →
```json
{
  "pk": "2026-02-23",
  "sk": "SUM_ESTIMATES~890~P1",
  "archiveFileKey": "PN_SERVICE_ORDER_ARCHIVE-afd8250812914a569466bfed7df9aada.bin",
  "firstWeekArchiveProcessedAt": "2026-05-28T13:20:01.574183006Z",
  "firstWeekNumberOfShipments": 7,
  "numberOfShipments": 8,
  "productType": "890",
  "province": "P1",
  "secondWeekArchiveProcessedAt": "2026-05-28T13:20:01.574183006Z",
  "secondWeekNumberOfShipments": 1
}
 ```

### Output GET_RESIDUAL_PAPERS

  ```json
{
  "statusCode": 200,
  "body": "{\"downloadUrl\":\"https://pn-delayer-storage-dev-pn-test-delayer-bucket.s3.eu-south-1.amazonaws.com/residual-papers/20260324094718.csv?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Content-Sha256=UNSIGNED-PAYLOAD&X-Amz-Credential=ASIA4CS2QL4MUTC2IBP4%2F20260324%2Feu-south-1%2Fs3%2Faws4_request&X-Amz-Date=20260324T094719Z&X-Amz-Expires=300&X-Amz-Security-Token=IQoJb3JpZ2luX2VjEMr%2F%2F%2F%2F%2F%2F%2F%2F%2F%2FwEaCmV1LXNvdXRoLTEiRzBFAiEAkq1MLkSu84Ab%2F5WSXrzGexiAHeFTQmfW7GnlLmvZO58CIHAPdNMhRdsrphstSP7mEoLNfYYn28Ez59DvPFzGkyi1KoAECJP%2F%2F%2F%2F%2F%2F%2F%2F%2F%2FwEQABoMODMwMTkyMjQ2NTUzIgwfnBdBTw43Yymk8scq1AOi48GW8BmuXXlcMJTnm5aa2gdbVzsBUELaKakXwLCuXRSiUSC%2BzpyRz9zBz8a07n9plJn%2FdmtkKy84%2BHrAHG3O7oGja%2BYru9MSlNmmxsuHVnDHQYttol%2BX49SuvI5I5yZNjWMaOfirsue%2B9SUAm8LiJ%2Bi%2F35fedfLfW8U01fzN94gKjLTp6J5nP%2F9ecbJY1%2FvwvqBpPD8CfQ0sg0ti3gT2qUa77jpQrbrd%2B0P8WMulRG1lcH8T6Jgwed%2F2OsNOk2GI8QbpnGvxmkr50PRAYrv0SfsZ0bJF6AsOVTjBcdkjDCjkpeFQWEyOc6%2BZjfaqQhVNwCUvIEmMAN0997%2FKGhe5ozPtcQYSWjusp0n1GjtwFShf8oUzI1C40IxDS%2BoJg4jc3EsaARRwq566zBfjZdJ9azTdtDBC0s7fJSVC5QltQxZw6KKi81FCaHt0dt2Ofu%2Fvf3GmNb%2Fn0IK3Q2yAwN2I%2FFg0TUF13pnCndvgDPtnDVG8XvTluWF%2B2rJ8LtnKs8iJ0EnLENQH6n6nyBmwRUODeoyr7CPvmnv99Qw2xKcJVNP3y6cegBbGe1EiYwmx3tcNxd3DMIPCJ0CEOeB0cMGBZ9mDejDDl6eqBXpQo%2B7olMDeEJkworuJzgY6oQFtEh6XTiHgAlNc7IUSYsAcRfJFVPVTfoFhwdxYJD%2Fr0ycup1G6soXluxzmd5b98XfDVnUDl5zJUrZXfR4yHyuVtAsr9B60s135GMtwgsBoc873W4OOBZswGcP8BxAEg6ftvgGCZmt%2FkidokFQqcXGUVBajNMyD1qoEqsY5a14fL0uPA%2FXSeQmRfVyD2hmokONA%2B9KlCMAigbs5cUoZtB8BxQ%3D%3D&X-Amz-Signature=a5874d4a17ec6cafa1cb7af14f46d27aac6c78445e563dad6e206ec18681a67e&X-Amz-SignedHeaders=host&x-amz-checksum-mode=ENABLED&x-id=GetObject\",\"expiresIn\":300,\"key\":\"residual-papers/20260324094718.csv\"}"
}
  ```

> Aggiungi nuove operazioni creando un nuovo modulo e registrandolo in `eventHandler.js` dentro l’oggetto `OPERATIONS`.

## Struttura del progetto

```
.
├── index.js               # Entrypoint Lambda
├── package.json           # Dipendenze e script
├── src/
│   └── app/
│       ├── eventHandler.js                             # Dispatcher delle operazioni
│       ├── getDelayerPaperDeliveriesByRequestId.js.js  # Implementazione operazione GET_BY_REQUEST_ID
│       ├── getUsedCapacity.js                          # Implementazione operazione GET_USED_CAPACITY
│       ├── getSenderLimit.js                           # Implementazione operazione GET_SENDER_LIMIT
│       ├── getUsedSenderLimit.js                       # Implementazione operazione GET_USED_SENDER_LIMIT
│       ├── importData.js                               # Implementazione operazione IMPORT_DATA
│       ├── runAlgorithm.js                             # Implementazione operazione RUN_ALGORITHM
│       ├── getDeclaredCapacity.js                      # Implementazione operazione GET_DECLARED_CAPACITY
│       ├── getPaperDelivery.js                         # Implementazione operazione GET_PAPER_DELIVERY
│       ├── getPresignedUrl.js                          # Implementazione operazione GET_PRESIGNED_URL
│       ├── getStatusExecution.js                       # Implementazione operazione GET_STATUS_EXECUTION
│       ├── insertMockCapacities.js                     # Implementazione operazione INSERT_MOCK_CAPACITIES
│       └── getCounters.js                              # Implementazione operazione GET_COUNTERS
│       └── getResidualPapers.js                        # Implementazione operazione GET_RESIDUAL_PAPERS
│       └── lib/
│            ├── athena.js # Athena client
│            └── s3.js     # S3 client
│            └── utils.js  # Classe di utils 
│   └── test/
│       ├── eventHandler.test.js # Test unitari (Nyc + aws-sdk-client-mock)
│       └── sample.csv     # Fixture di esempio
└── README.md
```


## Requisiti

* **Node.js 20.x** (runtime Lambda)
* **npm 9.x**

## Variabili d’ambiente

| Nome          | Descrizione                 | Obbligatoria |
|---------------|-----------------------------|--------------|
| `BUCKET_NAME` | Bucket S3 contenente il CSV | ✅ |
| `OBJECT_KEY`  | Key/Path dell’oggetto CSV   | ✅ |
| `SFN_ARN`     | ARN della Step Function     | ✅ |

## Setup locale
Dalla cartella testDelayerLambda

```bash
# Installa dipendenze
npm install

# Esegui test unitari
npm test
 