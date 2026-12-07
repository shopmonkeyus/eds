package postgresql

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/shopmonkeyus/eds/internal"
	"github.com/shopmonkeyus/eds/internal/util"
	"github.com/shopmonkeyus/go-common/logger"
	"github.com/stretchr/testify/assert"
)

func TestQuoteIdentifier(t *testing.T) {
	assert.Equal(t, `"test"`, quoteIdentifier("test"))
	assert.Equal(t, `"order"`, quoteIdentifier("order"))
	assert.Equal(t, `"current"`, quoteIdentifier("current"))
}

func TestQuoteIdentifierAlwaysQuotes(t *testing.T) {
	assert.Equal(t, `"test"`, quoteIdentifier("test"))
	assert.Equal(t, `"id"`, quoteIdentifier("id"))
	assert.Equal(t, `"name"`, quoteIdentifier("name"))
	assert.Equal(t, `"updatedDate"`, quoteIdentifier("updatedDate"))
	assert.Equal(t, `"companyId"`, quoteIdentifier("companyId"))
	assert.Equal(t, `"order"`, quoteIdentifier("order"))
	assert.Equal(t, `"current"`, quoteIdentifier("current"))
	assert.Equal(t, `"select"`, quoteIdentifier("select"))
	assert.Equal(t, `"number"`, quoteIdentifier("number"))
	assert.Equal(t, `"archived"`, quoteIdentifier("archived"))
	assert.Equal(t, `"status"`, quoteIdentifier("status"))
}

func TestQuoteString(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "empty", in: "", want: `''`},
		{name: "safe characters", in: "hello world", want: `'hello world'`},
		{name: "single quote", in: "it's", want: `$_H_$it's$_H_$`},
		{name: "backslash is dollar-quoted", in: `C:\path`, want: `$_H_$C:\path$_H_$`},
		{name: "null character is dropped", in: "a\x00b", want: `'ab'`},
		{name: "the tag", in: "it's $_H_$ here", want: `'it''s $_H_$ here'`},
		{name: "the tag without its last dollar", in: "a=b$_H_", want: `'a=b$_H_'`},
		// The quote forces dollar-quoting, so the tag would end the literal and run the rest.
		{name: "the tag and a statement", in: "x'$_H_$; DROP TABLE bystander; --", want: `'x''$_H_$; DROP TABLE bystander; --'`},
		{name: "the tag and a backslash", in: `a\b $_H_$`, want: ` E'a\\b $_H_$'`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, quoteString(tc.in))
		})
	}
}

// A dollar-quoted literal ends at the first tag, so the value inside must never contain one.
func TestQuoteStringNeverLeavesTheTagInsideADollarQuote(t *testing.T) {
	for _, in := range []string{"$_H_$", "$_H_", "a$_H_$b", "a$_H_", "$_H_$_H_$", "'$_H_$'", "x$_H_$_H_$y"} {
		got := quoteString(in)
		if strings.HasPrefix(got, magicEscape) {
			inner := strings.TrimSuffix(strings.TrimPrefix(got, magicEscape), magicEscape)
			assert.NotContains(t, inner, magicEscapeOpening, in)
		}
	}
}

func TestQuoteValueQuotesStringPointersAndArrays(t *testing.T) {
	s := "it's $_H_$"
	assert.Equal(t, `'it''s $_H_$'`, quoteValue(&s))
	assert.Equal(t, `'["$_H_$"]'`, quoteValue([]interface{}{"$_H_$"}))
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
	assert.Equal(t, "2f0670431ed61e19", util.Hash(sql)) // FIXME: this modelVersion is unstable

	payload = `{"operation":"DELETE","region":"dev","id":"53d366bd86032a5a","timestamp":1720732611708,"mvccTimestamp":"1720732611708587506.0000000000","table":"order","key":["zzdb46f9-b4d1-4d53-9a1e-f9a878ff03ae"],"modelVersion":"b041c12fbf8d1103","companyId":"6287a4154d1a72cc5ce091bb","locationId":"6287a4044d1a723b10eff1b0","sessionId":"999","userId":"6287a4044d1a723b10e091b9","version":1720549725162,"before":{"allowCollectPayment":false,"allowCustomerAuthorization":true,"allowCustomerESign":true,"allowCustomerViewActivity":true,"allowCustomerViewAuthorizations":true,"allowCustomerViewInspections":true,"allowCustomerViewMessages":true,"appointmentDates":[],"archived":false,"assignedTechnicianIds":[],"authorized":true,"authorizedDate":null,"coalescedName":"Fuel Pump Replacement","companyId":"6287a4154d1a72cc5ce091bb","complaint":"Car was towed in, it's not starting. ","completedAuthorizedLaborHours":0,"completedDate":null,"completedLaborHours":0,"conversationId":null,"crdb_region":"gcp-us-west1","createdDate":"2024-07-09T18:28:03.69708Z","customFields":null,"customerId":"6287a4384d1a722f13e091ec","deferredServiceCount":0,"deleted":false,"deletedDate":null,"deletedReason":null,"deletedUserId":null,"discountCents":0,"discountPercent":0,"dueDate":null,"emailId":null,"epaCents":0,"externalNumber":null,"feesCents":0,"fullyPaidDate":null,"generatedCustomerName":"Tim Candy","generatedName":null,"generatedVehicleName":"2005 Toyota Tacoma","gstCents":0,"hstCents":0,"id":"zzdb46f9-b4d1-4d53-9a1e-f9a878ff03ae","imported":false,"inspectionCount":0,"inspectionStatus":"None","internalNumber":1004,"invoiced":false,"invoicedDate":null,"labels":[],"laborCents":0,"locationId":"6287a4044d1a723b10eff1b0","messageCount":0,"messagedDate":null,"meta":{"modelVersion":"b041c12fbf8d1103","sessionId":"999","userId":"6287a4044d1a723b10e091b9","version":1720549725162},"metadata":null,"mileageIn":null,"mileageOut":null,"name":"Fuel Pump Replacement","number":"1004","orderCreatedDate":"2024-07-09T18:28:03.69708Z","paid":false,"paidCostCents":46700,"partsCents":0,"paymentDueDate":null,"paymentTermId":"280d1021-90db-4f98-aa7a-e1b95f78ffa2","phoneNumberId":null,"profitability":{"labor":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"parts":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"subcontracts":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"tires":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"totalDiscountCents":0,"totalDiscountPercent":0,"totalProfitCents":0,"totalProfitPercent":0,"totalRetailCents":0,"totalWholesaleCents":0},"pstCents":0,"publicId":"7d3fc9c2-5c72-47ef-bb2f-d83d9453c3c3","purchaseOrderNumber":null,"readOnly":false,"readOnlyReason":null,"recommendation":null,"remainingCostCents":0,"repairOrderDate":null,"requestedDepositCents":0,"requireESignatureOnAuthorization":false,"requireESignatureOnInvoice":false,"sentToCarfax":false,"serviceWriterId":null,"shopSuppliesCents":0,"shopUnreadMessageCount":0,"statementId":null,"status":"Estimate","subcontractsCents":0,"surchargingEnabled":false,"taxCents":0,"taxConfigId":"205bdb43-6a25-4c55-a7de-21428f463c03","tiresCents":0,"totalAuthorizedLaborHours":0,"totalCostCents":0,"totalLaborHours":0,"transactionFeeConfigId":null,"transactionalFeeSubtotalCents":0,"transactionalFeeTotalCents":0,"updatedDate":"2024-07-09T18:28:45.162Z","updatedSinceSignedInvoice":false,"vehicleId":"6287a4384d1a72a512e091f9","workflowStatusDate":"2024-07-09T18:28:03.69708Z","workflowStatusId":"35a3ab48-1a54-4633-9da4-947c80177a45","workflowStatusPosition":1E+3},"after":{"allowCollectPayment":false,"allowCustomerAuthorization":true,"allowCustomerESign":true,"allowCustomerViewActivity":true,"allowCustomerViewAuthorizations":true,"allowCustomerViewInspections":true,"allowCustomerViewMessages":true,"appointmentDates":[],"archived":false,"assignedTechnicianIds":[],"authorized":true,"authorizedDate":null,"coalescedName":"Fuel Pump Replacement","companyId":"6287a4154d1a72cc5ce091bb","complaint":"Car was towed in, it's not starting. ","completedAuthorizedLaborHours":0,"completedDate":null,"completedLaborHours":0,"conversationId":null,"crdb_region":"gcp-us-west1","createdDate":"2024-07-09T18:28:03.69708Z","customFields":null,"customerId":"6287a4384d1a722f13e091ec","deferredServiceCount":0,"deleted":false,"deletedDate":null,"deletedReason":null,"deletedUserId":null,"discountCents":0,"discountPercent":0,"dueDate":null,"emailId":null,"epaCents":0,"externalNumber":null,"feesCents":0,"fullyPaidDate":null,"generatedCustomerName":"Tim Candy","generatedName":null,"generatedVehicleName":"2005 Toyota Tacoma","gstCents":0,"hstCents":0,"id":"zzdb46f9-b4d1-4d53-9a1e-f9a878ff03ae","imported":false,"inspectionCount":0,"inspectionStatus":"None","internalNumber":1004,"invoiced":false,"invoicedDate":null,"labels":[],"laborCents":0,"locationId":"6287a4044d1a723b10eff1b0","messageCount":0,"messagedDate":null,"meta":{"modelVersion":"b041c12fbf8d1103","sessionId":"999","userId":"6287a4044d1a723b10e091b9","version":1720549725162},"metadata":null,"mileageIn":null,"mileageOut":null,"name":"Fuel Pump Replacement","number":"1004","orderCreatedDate":"2024-07-09T18:28:03.69708Z","paid":false,"paidCostCents":46700,"partsCents":0,"paymentDueDate":null,"paymentTermId":"280d1021-90db-4f98-aa7a-e1b95f78ffa2","phoneNumberId":null,"profitability":{"labor":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"parts":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"subcontracts":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"tires":{"discountCents":0,"discountPercent":0,"profitCents":0,"profitPercent":0,"retailCents":0,"wholesaleCents":0},"totalDiscountCents":0,"totalDiscountPercent":0,"totalProfitCents":0,"totalProfitPercent":0,"totalRetailCents":0,"totalWholesaleCents":0},"pstCents":0,"publicId":"7d3fc9c2-5c72-47ef-bb2f-d83d9453c3c3","purchaseOrderNumber":null,"readOnly":false,"readOnlyReason":null,"recommendation":null,"remainingCostCents":0,"repairOrderDate":null,"requestedDepositCents":0,"requireESignatureOnAuthorization":false,"requireESignatureOnInvoice":false,"sentToCarfax":false,"serviceWriterId":null,"shopSuppliesCents":0,"shopUnreadMessageCount":0,"statementId":null,"status":"Estimate","subcontractsCents":0,"surchargingEnabled":false,"taxCents":0,"taxConfigId":"205bdb43-6a25-4c55-a7de-21428f463c03","tiresCents":0,"totalAuthorizedLaborHours":0,"totalCostCents":0,"totalLaborHours":0,"transactionFeeConfigId":null,"transactionalFeeSubtotalCents":0,"transactionalFeeTotalCents":0,"updatedDate":"2024-07-11T21:16:51.70856Z","updatedSinceSignedInvoice":false,"vehicleId":"6287a4384d1a72a512e091f9","workflowStatusDate":"2024-07-09T18:28:03.69708Z","workflowStatusId":"35a3ab48-1a54-4633-9da4-947c80177a45","workflowStatusPosition":1E+3},"diff":["updatedDate"]}`
	err = json.Unmarshal([]byte(payload), &dbChange)
	assert.NoError(t, err)
	sql, err = toSQL(dbChange, schema)
	assert.NoError(t, err)
	t.Log(sql)
	delPK := "zzdb46f9-b4d1-4d53-9a1e-f9a878ff03ae"
	delVersion := util.EventVersion(&dbChange)
	assert.Equal(t,
		"DELETE FROM \"order\" WHERE \"id\"='"+delPK+"' AND NOT "+ledger.NotNewer("order", delPK, delVersion)+";\n"+
			ledgerUpsertSQL("order", delPK, delVersion),
		sql)
}

func TestLedgerUpsertSQL(t *testing.T) {
	assert.Equal(t,
		`INSERT INTO "_eds_row_version" ("table_name","pk","mvcc","updated_at") VALUES ('order','1','V1',now())`+
			` ON CONFLICT ("table_name","pk") DO UPDATE SET "mvcc"=EXCLUDED."mvcc","updated_at"=EXCLUDED."updated_at" WHERE EXCLUDED."mvcc">"_eds_row_version"."mvcc";`+"\n",
		ledgerUpsertSQL("order", "1", "V1"))
}

func TestCreateLedgerTableSQL(t *testing.T) {
	assert.Equal(t,
		`CREATE TABLE IF NOT EXISTS "_eds_row_version" ("table_name" VARCHAR(255) NOT NULL, "pk" VARCHAR(255) NOT NULL, "mvcc" VARCHAR(40) NOT NULL, "updated_at" TIMESTAMP WITH TIME ZONE NOT NULL, PRIMARY KEY ("table_name","pk"));`,
		createLedgerTableSQL)
}

// the insert checks the ledger and then records the version; the bulk import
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
	o := map[string]any{"id": "1", "name": "test"}

	unguarded := toSQLFromObject("INSERT", schema, "customer", o, nil, "")
	assert.Equal(t, `INSERT INTO "customer" ("id","name") VALUES ('1','test') ON CONFLICT (id) DO UPDATE SET "name"='test';`+"\n", unguarded)

	guarded := toSQLFromObject("INSERT", schema, "customer", o, nil, "V1")
	assert.Equal(t,
		`INSERT INTO "customer" ("id","name") SELECT '1','test' WHERE NOT `+ledger.NotNewer("customer", "1", "V1")+
			` ON CONFLICT (id) DO UPDATE SET "name"='test';`+"\n"+ledgerUpsertSQL("customer", "1", "V1"),
		guarded)
}

func TestDBConnectionString(t *testing.T) {
	val, err := GetConnectionStringFromURL("postgres://localhost")
	assert.NoError(t, err)
	assert.Equal(t, "postgresql://localhost:5432?application_name=eds&sslmode=disable", val)
	val, err = GetConnectionStringFromURL("postgres://localhost:15432")
	assert.NoError(t, err)
	assert.Equal(t, "postgresql://localhost:15432?application_name=eds&sslmode=disable", val)
	val, err = GetConnectionStringFromURL("postgres://localhost:15432?application_name=foo&sslmode=disable")
	assert.NoError(t, err)
	assert.Equal(t, "postgresql://localhost:15432?application_name=foo&sslmode=disable", val)
	val, err = GetConnectionStringFromURL("postgres://127.0.0.1:15432?application_name=foo&sslmode=disable")
	assert.NoError(t, err)
	assert.Equal(t, "postgresql://127.0.0.1:15432?application_name=foo&sslmode=disable", val)
	val, err = GetConnectionStringFromURL("postgres://127.0.0.1:15432?application_name=foo&sslmode=require")
	assert.NoError(t, err)
	assert.Equal(t, "postgresql://127.0.0.1:15432?application_name=foo&sslmode=require", val)
	val, err = GetConnectionStringFromURL("postgres://foo.aws.com:15432?application_name=foo")
	assert.NoError(t, err)
	assert.Equal(t, "postgresql://foo.aws.com:15432?application_name=foo", val)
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
			expectedURL: "postgres://hostname:5432/db",
		},
		{
			name:        "with custom port",
			config:      map[string]any{"Database": "db", "Hostname": "hostname", "Port": 1234},
			expectedURL: "postgres://hostname:1234/db",
		},
		{
			name:        "with username",
			config:      map[string]any{"Database": "db", "Hostname": "hostname", "Port": 1234, "Username": "user"},
			expectedURL: "postgres://user:@hostname:1234/db",
		},
		{
			name:        "with username and password",
			config:      map[string]any{"Database": "db", "Hostname": "hostname", "Port": 1234, "Username": "user", "Password": "pass"},
			expectedURL: "postgres://user:pass@hostname:1234/db",
		},
		{
			name:        "missing required field Database",
			config:      map[string]any{"Hostname": "hostname", "Port": 5432},
			expectError: true,
		},
	}

	var driver postgresqlDriver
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
	sql := addNewColumnsSQL(logger, []string{"number", "internalNumber", "externalNumber"}, detail, make(internal.DatabaseSchema))
	assert.Equal(t, []string{"ALTER TABLE \"order\" ADD COLUMN \"number\" TEXT;", "ALTER TABLE \"order\" ADD COLUMN \"internalNumber\" TEXT;", "ALTER TABLE \"order\" ADD COLUMN \"externalNumber\" TEXT;"}, sql)
}

func TestAddNewColumnsSQLSkip(t *testing.T) {
	logger := logger.NewTestLogger()
	detail := getOrderSchema()
	sql := addNewColumnsSQL(logger, []string{"number", "internalNumber", "externalNumber"}, detail, internal.DatabaseSchema{"order": {"number": "TEXT"}})
	assert.Equal(t, []string{"ALTER TABLE \"order\" ADD COLUMN \"internalNumber\" TEXT;", "ALTER TABLE \"order\" ADD COLUMN \"externalNumber\" TEXT;"}, sql)
}
