package mysql

import (
	"encoding/json"
	"math"
	"os"
	"testing"
	"time"

	"github.com/shopmonkeyus/eds/internal"
	"github.com/shopmonkeyus/eds/internal/util"
	"github.com/shopmonkeyus/go-common/logger"
	"github.com/stretchr/testify/assert"
)

func TestQuoteIdentifier(t *testing.T) {
	assert.Equal(t, "`test`", quoteIdentifier("test"))
	assert.Equal(t, "`order`", quoteIdentifier("order"))
	assert.Equal(t, "`current`", quoteIdentifier("current"))
}

func TestQuoteIdentifierAlwaysQuotes(t *testing.T) {
	assert.Equal(t, "`test`", quoteIdentifier("test"))
	assert.Equal(t, "`id`", quoteIdentifier("id"))
	assert.Equal(t, "`name`", quoteIdentifier("name"))
	assert.Equal(t, "`updatedDate`", quoteIdentifier("updatedDate"))
	assert.Equal(t, "`companyId`", quoteIdentifier("companyId"))
	assert.Equal(t, "`order`", quoteIdentifier("order"))
	assert.Equal(t, "`current`", quoteIdentifier("current"))
	assert.Equal(t, "`select`", quoteIdentifier("select"))
	assert.Equal(t, "`number`", quoteIdentifier("number"))
	assert.Equal(t, "`archived`", quoteIdentifier("archived"))
	assert.Equal(t, "`status`", quoteIdentifier("status"))
}

func TestQuoteValue(t *testing.T) {
	assert.Equal(t, "'test'", quoteValue("test"))
	assert.Equal(t, "_utf8mb4 X'74657374207769746820612027686927'", quoteValue("test with a 'hi'"))
	assert.Equal(t, "_utf8mb4 X'615c'", quoteValue(`a\`))
	assert.Equal(t, "_utf8mb4 X'610062'", quoteValue("a\x00b"))
	assert.Equal(t, "'line\nbreak \"quoted\"'", quoteValue("line\nbreak \"quoted\""))
	assert.Equal(t, "X'00ff'", quoteValue([]byte{0, 255}))
	assert.Equal(t, `'a','b'`, quoteValue([]string{"a", "b"}))
	assert.Equal(t, "1", quoteValue(1))
	assert.Equal(t, "-8", quoteValue(int8(-8)))
	assert.Equal(t, "-16", quoteValue(int16(-16)))
	assert.Equal(t, "-32", quoteValue(int32(-32)))
	assert.Equal(t, "-64", quoteValue(int64(-64)))
	assert.Equal(t, "1", quoteValue(uint(1)))
	assert.Equal(t, "8", quoteValue(uint8(8)))
	assert.Equal(t, "16", quoteValue(uint16(16)))
	assert.Equal(t, "32", quoteValue(uint32(32)))
	assert.Equal(t, "64", quoteValue(uint64(64)))
	assert.Equal(t, "1.5", quoteValue(float32(1.5)))
	assert.Equal(t, "1.1", quoteValue(1.1))
	assert.Equal(t, "1", quoteValue(true))
	assert.Equal(t, "0", quoteValue(false))
	assert.Equal(t, "NULL", quoteValue(nil))
	assert.Equal(t, "NULL", quoteValue([]byte(nil)))
	assert.Equal(t, `'{"a":1}'`, quoteValue(json.RawMessage(`{"a":1}`)))
	assert.Equal(t, "1.5,2.5", quoteValue([]float32{1.5, 2.5}))
	assert.Equal(t, "1.1,2.2", quoteValue([]float64{1.1, 2.2}))
	assert.Equal(t, `'{"a":"b"}'`, quoteValue(map[string]any{"a": "b"}))
	assert.Equal(t, `'[{"a":"b"}]'`, quoteValue([]interface{}{map[string]any{"a": "b"}}))
	tv := time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)
	assert.Equal(t, `'2021-01-01 00:00:00'`, quoteValue(tv))
	assert.Equal(t, `'2021-01-01 00:00:00'`, quoteValue(&tv))
	var zeroTime time.Time
	assert.Equal(t, "'0000-00-00'", quoteValue(zeroTime))
	assert.Equal(t, "'0000-00-00'", quoteValue(&zeroTime))
	assert.Equal(t, `'2024-07-09 18:28:03.69708'`, quoteValue("2024-07-09T18:28:03.69708Z"))
	assert.Equal(t, `'2024-07-09 18:28:03'`, quoteValue("2024-07-09T18:28:03Z"))
	assert.Equal(t, `'1970-01-01 00:00:01'`, quoteValue("1960-01-01T00:00:00Z"))

	// reflection fallback cases
	type myInt int32
	type myUint uint32
	type myFloat32 float32
	type myFloat64 float64
	type myBool bool
	type myString string
	assert.Equal(t, "-7", quoteValue(myInt(-7)))
	assert.Equal(t, "7", quoteValue(myUint(7)))
	assert.Equal(t, "1.5", quoteValue(myFloat32(1.5)))
	assert.Equal(t, "2.5", quoteValue(myFloat64(2.5)))
	assert.Equal(t, "1", quoteValue(myBool(true)))
	assert.Equal(t, "'hello'", quoteValue(myString("hello")))
	assert.Panics(t, func() { quoteValue(struct{}{}) })
}

func TestAppendSQLArgInt(t *testing.T) {
	type customInt int64

	assert.Equal(t, "0", string(appendSQLArgInt(nil, int(0))))
	assert.Equal(t, "-128", string(appendSQLArgInt(nil, int8(math.MinInt8))))
	assert.Equal(t, "32767", string(appendSQLArgInt(nil, int16(math.MaxInt16))))
	assert.Equal(t, "-2147483648", string(appendSQLArgInt(nil, int32(math.MinInt32))))
	assert.Equal(t, "9223372036854775807", string(appendSQLArgInt(nil, int64(math.MaxInt64))))
	assert.Equal(t, "-9223372036854775808", string(appendSQLArgInt(nil, int64(math.MinInt64))))
	assert.Equal(t, "-42", string(appendSQLArgInt(nil, customInt(-42))))
	assert.Equal(t, "prefix:123", string(appendSQLArgInt([]byte("prefix:"), 123)))
}

func TestAppendSQLArgUint(t *testing.T) {
	type customUint uint64

	assert.Equal(t, "0", string(appendSQLArgUint(nil, uint(0))))
	assert.Equal(t, "255", string(appendSQLArgUint(nil, uint8(math.MaxUint8))))
	assert.Equal(t, "65535", string(appendSQLArgUint(nil, uint16(math.MaxUint16))))
	assert.Equal(t, "4294967295", string(appendSQLArgUint(nil, uint32(math.MaxUint32))))
	assert.Equal(t, "18446744073709551615", string(appendSQLArgUint(nil, uint64(math.MaxUint64))))
	assert.Equal(t, "42", string(appendSQLArgUint(nil, customUint(42))))
	assert.Equal(t, "prefix:123", string(appendSQLArgUint([]byte("prefix:"), uint(123))))
}

func getOrderSchema() *internal.Schema {
	buf, err := os.ReadFile("../testdata/order_schema_b041c12fbf8d1103.json")
	if err != nil {
		panic(err)
	}
	var schema internal.Schema
	if err := json.Unmarshal(buf, &schema); err != nil {
		panic(err)
	}
	return &schema
}

func TestDBChanges(t *testing.T) {
	schema := getOrderSchema()

	var payload = `{"operation":"UPDATE","region":"dev","id":"53d366bd86032a5a","timestamp":1720732611708,"mvccTimestamp":"1720732611708587506.0000000000","table":"order","key":["zzdb46f9-b4d1-4d53-9a1e-f9a878ff03ae"],"modelVersion":"b041c12fbf8d1103","companyId":"6287a4154d1a72cc5ce091bb","locationId":"6287a4044d1a723b10eff1b0","sessionId":"999","userId":"6287a4044d1a723b10e091b9","version":1720549725162,"before":{"allowCollectPayment":false,"allowCustomerAuthorization":true,"allowCustomerESign":true,"allowCustomerViewActivity":true,"allowCustomerViewAuthorizations":true,"allowCustomerViewInspections":true,"allowCustomerViewMessages":true,"appointmentDates":[],"archived":false,"assignedTechnicianIds":[],"authorized":true,"authorizedDate":null,"coalescedName":"Fuel Pump Replacement","companyId":"6287a4154d1a72cc5ce091bb","complaint":"Car was towed in, it's not starting. ","completedAuthorizedLaborHours":0,"completedDate":null,"completedLaborHours":0,"conversationId":null,"crdb_region":"gcp-us-west1","createdDate":"2024-07-09T18:28:03.69708Z","customFields":null,"customerId":"6287a4384d1a722f13e091ec","deferredServiceCount":0,"deleted":false,"deletedDate":null,"deletedReason":null,"deletedUserId":null,"discountCents":0,"discountPercent":0,"dueDate":null,"emailId":null,"epaCents":0,"externalNumber":null,"feesCents":0,"fullyPaidDate":null,"generatedCustomerName":"Tim Candy","generatedName":null,"generatedVehicleName":"2005 Toyota Tacoma","gstCents":0,"hstCents":0,"id":"zzdb46f9-b4d1-4d53-9a1e-f9a878ff03ae","imported":false,"inspectionCount":0,"inspectionStatus":"None","internalNumber":1004,"invoiced":false,"invoicedDate":null,"labels":[],"laborCents":0,"locationId":"6287a4044d1a723b10eff1b0","messageCount":0,"messagedDate":null,"meta":{"modelVersion":"b041c12fbf8d1103","sessionId":"999","userId":"6287a4044d1a723b10e091b9","version":1720549725162},"metadata":null,"mileageIn":null,"mileageOut":null,"name":"Fuel Pump Replacement","number":"1004","orderCreatedDate":"2024-07-09T18:28:03.69708Z","paid":false,"paidCostCents":46700,"partsCents":0,"paymentDueDate":null,"paymentTermId":"280d1021-90db-4f98-aa7a-e1b95f78ffa2","phoneNumberId":null,"profitability":{"labor":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"parts":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"subcontracts":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"tires":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"totalDiscountCents":0,"totalDiscountPercent":0,"totalProfitCents":0,"totalProfitPercent":0,"totalRetailCents":0,"totalWholesaleCents":0},"pstCents":0,"publicId":"7d3fc9c2-5c72-47ef-bb2f-d83d9453c3c3","purchaseOrderNumber":null,"readOnly":false,"readOnlyReason":null,"recommendation":null,"remainingCostCents":0,"repairOrderDate":null,"requestedDepositCents":0,"requireESignatureOnAuthorization":false,"requireESignatureOnInvoice":false,"sentToCarfax":false,"serviceWriterId":null,"shopSuppliesCents":0,"shopUnreadMessageCount":0,"statementId":null,"status":"Estimate","subcontractsCents":0,"surchargingEnabled":false,"taxCents":0,"taxConfigId":"205bdb43-6a25-4c55-a7de-21428f463c03","tiresCents":0,"totalAuthorizedLaborHours":0,"totalCostCents":0,"totalLaborHours":0,"transactionFeeConfigId":null,"transactionalFeeSubtotalCents":0,"transactionalFeeTotalCents":0,"updatedDate":"2024-07-09T18:28:45.162Z","updatedSinceSignedInvoice":false,"vehicleId":"6287a4384d1a72a512e091f9","workflowStatusDate":"2024-07-09T18:28:03.69708Z","workflowStatusId":"35a3ab48-1a54-4633-9da4-947c80177a45","workflowStatusPosition":1E+3},"after":{"allowCollectPayment":false,"allowCustomerAuthorization":true,"allowCustomerESign":true,"allowCustomerViewActivity":true,"allowCustomerViewAuthorizations":true,"allowCustomerViewInspections":true,"allowCustomerViewMessages":true,"appointmentDates":[],"archived":false,"assignedTechnicianIds":[],"authorized":true,"authorizedDate":null,"coalescedName":"Fuel Pump Replacement","companyId":"6287a4154d1a72cc5ce091bb","complaint":"Car was towed in, it's not starting. ","completedAuthorizedLaborHours":0,"completedDate":null,"completedLaborHours":0,"conversationId":null,"crdb_region":"gcp-us-west1","createdDate":"2024-07-09T18:28:03.69708Z","customFields":null,"customerId":"6287a4384d1a722f13e091ec","deferredServiceCount":0,"deleted":false,"deletedDate":null,"deletedReason":null,"deletedUserId":null,"discountCents":0,"discountPercent":0,"dueDate":null,"emailId":null,"epaCents":0,"externalNumber":null,"feesCents":0,"fullyPaidDate":null,"generatedCustomerName":"Tim Candy","generatedName":null,"generatedVehicleName":"2005 Toyota Tacoma","gstCents":0,"hstCents":0,"id":"zzdb46f9-b4d1-4d53-9a1e-f9a878ff03ae","imported":false,"inspectionCount":0,"inspectionStatus":"None","internalNumber":1004,"invoiced":false,"invoicedDate":null,"labels":[],"laborCents":0,"locationId":"6287a4044d1a723b10eff1b0","messageCount":0,"messagedDate":null,"meta":{"modelVersion":"b041c12fbf8d1103","sessionId":"999","userId":"6287a4044d1a723b10e091b9","version":1720549725162},"metadata":null,"mileageIn":null,"mileageOut":null,"name":"Fuel Pump Replacement","number":"1004","orderCreatedDate":"2024-07-09T18:28:03.69708Z","paid":false,"paidCostCents":46700,"partsCents":0,"paymentDueDate":null,"paymentTermId":"280d1021-90db-4f98-aa7a-e1b95f78ffa2","phoneNumberId":null,"profitability":{"labor":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"parts":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"subcontracts":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"tires":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"totalDiscountCents":0,"totalDiscountPercent":0,"totalProfitCents":0,"totalProfitPercent":0,"totalRetailCents":0,"totalWholesaleCents":0},"pstCents":0,"publicId":"7d3fc9c2-5c72-47ef-bb2f-d83d9453c3c3","purchaseOrderNumber":null,"readOnly":false,"readOnlyReason":null,"recommendation":null,"remainingCostCents":0,"repairOrderDate":null,"requestedDepositCents":0,"requireESignatureOnAuthorization":false,"requireESignatureOnInvoice":false,"sentToCarfax":false,"serviceWriterId":null,"shopSuppliesCents":0,"shopUnreadMessageCount":0,"statementId":null,"status":"Estimate","subcontractsCents":0,"surchargingEnabled":false,"taxCents":0,"taxConfigId":"205bdb43-6a25-4c55-a7de-21428f463c03","tiresCents":0,"totalAuthorizedLaborHours":0,"totalCostCents":0,"totalLaborHours":0,"transactionFeeConfigId":null,"transactionalFeeSubtotalCents":0,"transactionalFeeTotalCents":0,"updatedDate":"2024-07-11T21:16:51.70856Z","updatedSinceSignedInvoice":false,"vehicleId":"6287a4384d1a72a512e091f9","workflowStatusDate":"2024-07-09T18:28:03.69708Z","workflowStatusId":"35a3ab48-1a54-4633-9da4-947c80177a45","workflowStatusPosition":1E+3},"diff":["updatedDate"]}`
	var dbChange internal.DBChangeEvent
	assert.NoError(t, json.Unmarshal([]byte(payload), &dbChange))
	sql, err := toSQL(dbChange, schema)
	assert.NoError(t, err)
	t.Log(sql)
	assert.Equal(t, "7b2a0ffde6913fff", util.Hash(sql)) // FIXME this modelVersion is unstable

	payload = `{"operation":"DELETE","region":"dev","id":"53d366bd86032a5a","timestamp":1720732611708,"mvccTimestamp":"1720732611708587506.0000000000","table":"order","key":["zzdb46f9-b4d1-4d53-9a1e-f9a878ff03ae"],"modelVersion":"b041c12fbf8d1103","companyId":"6287a4154d1a72cc5ce091bb","locationId":"6287a4044d1a723b10eff1b0","sessionId":"999","userId":"6287a4044d1a723b10e091b9","version":1720549725162,"before":{"allowCollectPayment":false,"allowCustomerAuthorization":true,"allowCustomerESign":true,"allowCustomerViewActivity":true,"allowCustomerViewAuthorizations":true,"allowCustomerViewInspections":true,"allowCustomerViewMessages":true,"appointmentDates":[],"archived":false,"assignedTechnicianIds":[],"authorized":true,"authorizedDate":null,"coalescedName":"Fuel Pump Replacement","companyId":"6287a4154d1a72cc5ce091bb","complaint":"Car was towed in, it's not starting. ","completedAuthorizedLaborHours":0,"completedDate":null,"completedLaborHours":0,"conversationId":null,"crdb_region":"gcp-us-west1","createdDate":"2024-07-09T18:28:03.69708Z","customFields":null,"customerId":"6287a4384d1a722f13e091ec","deferredServiceCount":0,"deleted":false,"deletedDate":null,"deletedReason":null,"deletedUserId":null,"discountCents":0,"discountPercent":0,"dueDate":null,"emailId":null,"epaCents":0,"externalNumber":null,"feesCents":0,"fullyPaidDate":null,"generatedCustomerName":"Tim Candy","generatedName":null,"generatedVehicleName":"2005 Toyota Tacoma","gstCents":0,"hstCents":0,"id":"zzdb46f9-b4d1-4d53-9a1e-f9a878ff03ae","imported":false,"inspectionCount":0,"inspectionStatus":"None","internalNumber":1004,"invoiced":false,"invoicedDate":null,"labels":[],"laborCents":0,"locationId":"6287a4044d1a723b10eff1b0","messageCount":0,"messagedDate":null,"meta":{"modelVersion":"b041c12fbf8d1103","sessionId":"999","userId":"6287a4044d1a723b10e091b9","version":1720549725162},"metadata":null,"mileageIn":null,"mileageOut":null,"name":"Fuel Pump Replacement","number":"1004","orderCreatedDate":"2024-07-09T18:28:03.69708Z","paid":false,"paidCostCents":46700,"partsCents":0,"paymentDueDate":null,"paymentTermId":"280d1021-90db-4f98-aa7a-e1b95f78ffa2","phoneNumberId":null,"profitability":{"labor":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"parts":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"subcontracts":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"tires":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"totalDiscountCents":0,"totalDiscountPercent":0,"totalProfitCents":0,"totalProfitPercent":0,"totalRetailCents":0,"totalWholesaleCents":0},"pstCents":0,"publicId":"7d3fc9c2-5c72-47ef-bb2f-d83d9453c3c3","purchaseOrderNumber":null,"readOnly":false,"readOnlyReason":null,"recommendation":null,"remainingCostCents":0,"repairOrderDate":null,"requestedDepositCents":0,"requireESignatureOnAuthorization":false,"requireESignatureOnInvoice":false,"sentToCarfax":false,"serviceWriterId":null,"shopSuppliesCents":0,"shopUnreadMessageCount":0,"statementId":null,"status":"Estimate","subcontractsCents":0,"surchargingEnabled":false,"taxCents":0,"taxConfigId":"205bdb43-6a25-4c55-a7de-21428f463c03","tiresCents":0,"totalAuthorizedLaborHours":0,"totalCostCents":0,"totalLaborHours":0,"transactionFeeConfigId":null,"transactionalFeeSubtotalCents":0,"transactionalFeeTotalCents":0,"updatedDate":"2024-07-09T18:28:45.162Z","updatedSinceSignedInvoice":false,"vehicleId":"6287a4384d1a72a512e091f9","workflowStatusDate":"2024-07-09T18:28:03.69708Z","workflowStatusId":"35a3ab48-1a54-4633-9da4-947c80177a45","workflowStatusPosition":1E+3},"after":{"allowCollectPayment":false,"allowCustomerAuthorization":true,"allowCustomerESign":true,"allowCustomerViewActivity":true,"allowCustomerViewAuthorizations":true,"allowCustomerViewInspections":true,"allowCustomerViewMessages":true,"appointmentDates":[],"archived":false,"assignedTechnicianIds":[],"authorized":true,"authorizedDate":null,"coalescedName":"Fuel Pump Replacement","companyId":"6287a4154d1a72cc5ce091bb","complaint":"Car was towed in, it's not starting. ","completedAuthorizedLaborHours":0,"completedDate":null,"completedLaborHours":0,"conversationId":null,"crdb_region":"gcp-us-west1","createdDate":"2024-07-09T18:28:03.69708Z","customFields":null,"customerId":"6287a4384d1a722f13e091ec","deferredServiceCount":0,"deleted":false,"deletedDate":null,"deletedReason":null,"deletedUserId":null,"discountCents":0,"discountPercent":0,"dueDate":null,"emailId":null,"epaCents":0,"externalNumber":null,"feesCents":0,"fullyPaidDate":null,"generatedCustomerName":"Tim Candy","generatedName":null,"generatedVehicleName":"2005 Toyota Tacoma","gstCents":0,"hstCents":0,"id":"zzdb46f9-b4d1-4d53-9a1e-f9a878ff03ae","imported":false,"inspectionCount":0,"inspectionStatus":"None","internalNumber":1004,"invoiced":false,"invoicedDate":null,"labels":[],"laborCents":0,"locationId":"6287a4044d1a723b10eff1b0","messageCount":0,"messagedDate":null,"meta":{"modelVersion":"b041c12fbf8d1103","sessionId":"999","userId":"6287a4044d1a723b10e091b9","version":1720549725162},"metadata":null,"mileageIn":null,"mileageOut":null,"name":"Fuel Pump Replacement","number":"1004","orderCreatedDate":"2024-07-09T18:28:03.69708Z","paid":false,"paidCostCents":46700,"partsCents":0,"paymentDueDate":null,"paymentTermId":"280d1021-90db-4f98-aa7a-e1b95f78ffa2","phoneNumberId":null,"profitability":{"labor":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"parts":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"subcontracts":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"tires":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"totalDiscountCents":0,"totalDiscountPercent":0,"totalProfitCents":0,"totalProfitPercent":0,"totalRetailCents":0,"totalWholesaleCents":0},"pstCents":0,"publicId":"7d3fc9c2-5c72-47ef-bb2f-d83d9453c3c3","purchaseOrderNumber":null,"readOnly":false,"readOnlyReason":null,"recommendation":null,"remainingCostCents":0,"repairOrderDate":null,"requestedDepositCents":0,"requireESignatureOnAuthorization":false,"requireESignatureOnInvoice":false,"sentToCarfax":false,"serviceWriterId":null,"shopSuppliesCents":0,"shopUnreadMessageCount":0,"statementId":null,"status":"Estimate","subcontractsCents":0,"surchargingEnabled":false,"taxCents":0,"taxConfigId":"205bdb43-6a25-4c55-a7de-21428f463c03","tiresCents":0,"totalAuthorizedLaborHours":0,"totalCostCents":0,"totalLaborHours":0,"transactionFeeConfigId":null,"transactionalFeeSubtotalCents":0,"transactionalFeeTotalCents":0,"updatedDate":"2024-07-11T21:16:51.70856Z","updatedSinceSignedInvoice":false,"vehicleId":"6287a4384d1a72a512e091f9","workflowStatusDate":"2024-07-09T18:28:03.69708Z","workflowStatusId":"35a3ab48-1a54-4633-9da4-947c80177a45","workflowStatusPosition":1E+3},"diff":["updatedDate"]}`
	err = json.Unmarshal([]byte(payload), &dbChange)
	assert.NoError(t, err)
	sql, err = toSQL(dbChange, schema)
	assert.NoError(t, err)
	t.Log(sql)
	delPK := "zzdb46f9-b4d1-4d53-9a1e-f9a878ff03ae"
	delVersion := util.EventVersion(&dbChange)
	assert.Equal(t,
		"DELETE FROM `order` WHERE `id`='"+delPK+"' AND NOT "+ledger.NotNewer("order", delPK, delVersion)+";\n"+
			ledgerUpsertSQL("order", delPK, delVersion),
		sql)
}

func TestLedgerUpsertSQL(t *testing.T) {
	assert.Equal(t,
		"INSERT INTO `_eds_row_version` (`table_name`,`pk`,`mvcc`,`updated_at`) VALUES ('order','1','V1',NOW())"+
			" ON DUPLICATE KEY UPDATE `mvcc`=IF(VALUES(`mvcc`)>`mvcc`,VALUES(`mvcc`),`mvcc`),`updated_at`=IF(VALUES(`mvcc`)>`mvcc`,VALUES(`updated_at`),`updated_at`);\n",
		ledgerUpsertSQL("order", "1", "V1"))
}

func TestCreateLedgerTableSQL(t *testing.T) {
	assert.Equal(t,
		"CREATE TABLE IF NOT EXISTS `_eds_row_version` (`table_name` VARCHAR(255) NOT NULL, `pk` VARCHAR(255) NOT NULL, `mvcc` VARCHAR(40) NOT NULL, `updated_at` TIMESTAMP NOT NULL, PRIMARY KEY (`table_name`,`pk`)) CHARACTER SET=utf8mb4;",
		createLedgerTableSQL)
}

// the upsert checks the ledger and then records the version; the bulk import
// path does neither
func TestUpsertGuardedByLedger(t *testing.T) {
	schema := &internal.Schema{
		Table:       "customer",
		PrimaryKeys: []string{"id"},
		Properties: map[string]internal.SchemaProperty{
			"id":   {Type: "string"},
			"name": {Type: "string"},
		},
	}
	event := internal.DBChangeEvent{After: json.RawMessage(`{"id":"1","name":"test"}`)}

	unguarded, err := toSQLFromObject("INSERT", schema, "customer", event, nil, "")
	assert.NoError(t, err)
	assert.Equal(t, "INSERT INTO `customer` (`id`,`name`) VALUES ('1','test') ON DUPLICATE KEY UPDATE `name`='test';\n", unguarded)

	guarded, err := toSQLFromObject("INSERT", schema, "customer", event, nil, "V1")
	assert.NoError(t, err)
	assert.Equal(t,
		"INSERT INTO `customer` (`id`,`name`) SELECT '1','test' FROM DUAL WHERE NOT "+ledger.NotNewer("customer", "1", "V1")+
			" ON DUPLICATE KEY UPDATE `name`='test';\n"+ledgerUpsertSQL("customer", "1", "V1"),
		guarded)
}

func TestParseDSN(t *testing.T) {
	dsn, err := ParseURLToDSN("mysql://root:password@localhost:3306/dbname")
	assert.NoError(t, err)
	assert.Equal(t, "root:password@tcp(localhost:3306)/dbname?multiStatements=true", dsn)
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name        string
		config      map[string]any
		expectedURL string
		expectError bool
	}{
		{
			name:        "minimal config",
			config:      map[string]any{"Database": "db", "Hostname": "hostname"},
			expectedURL: "mysql://hostname:3306/db",
		},
		{
			name:        "with custom port",
			config:      map[string]any{"Database": "db", "Hostname": "hostname", "Port": 1234},
			expectedURL: "mysql://hostname:1234/db",
		},
		{
			name:        "with username",
			config:      map[string]any{"Database": "db", "Hostname": "hostname", "Port": 1234, "Username": "user"},
			expectedURL: "mysql://user:@hostname:1234/db",
		},
		{
			name:        "with username and password",
			config:      map[string]any{"Database": "db", "Hostname": "hostname", "Port": 1234, "Username": "user", "Password": "pass"},
			expectedURL: "mysql://user:pass@hostname:1234/db",
		},
		{
			name:        "missing required field Hostname",
			config:      map[string]any{"Database": "db", "Port": 3306},
			expectError: true,
		},
	}

	var driver mysqlDriver
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url, errs := driver.Validate(tt.config)
			if tt.expectError {
				assert.GreaterOrEqual(t, len(errs), 1)
				assert.Equal(t, "", url)
			} else {
				assert.Empty(t, errs)
				assert.Equal(t, tt.expectedURL, url)
			}
		})
	}
}

func TestAddNewColumnsSQL(t *testing.T) {
	logger := logger.NewTestLogger()

	detail := getOrderSchema()
	sqls := addNewColumnsSQL(logger, []string{"number", "internalNumber", "externalNumber"}, detail, make(internal.DatabaseSchema))
	assert.Equal(t, []string{"ALTER TABLE `order` ADD COLUMN `number` TEXT;", "ALTER TABLE `order` ADD COLUMN `internalNumber` TEXT;", "ALTER TABLE `order` ADD COLUMN `externalNumber` TEXT;"}, sqls)
}

func TestAddNewColumnsSQLSkip(t *testing.T) {
	logger := logger.NewTestLogger()
	detail := getOrderSchema()
	sqls := addNewColumnsSQL(logger, []string{"number", "internalNumber", "externalNumber"}, detail, internal.DatabaseSchema{"order": {"number": "TEXT"}})
	assert.Equal(t, []string{"ALTER TABLE `order` ADD COLUMN `internalNumber` TEXT;", "ALTER TABLE `order` ADD COLUMN `externalNumber` TEXT;"}, sqls)
}
