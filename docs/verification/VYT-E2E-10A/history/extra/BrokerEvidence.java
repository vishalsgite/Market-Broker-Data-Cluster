package com.marketdata.historical.archive;
public class BrokerEvidence {
    public static void main(String[] args) throws Exception {
        var fixture = new ArchiveVintageTest();
        fixture.fixedRevisionAndRejectedAmendmentRemainDiagnosticOnly();
        fixture.bulkApprovalValidatesEveryRowWithoutLeakingPartialChanges();
        System.out.println("HIS-30 diagnostic read PASS, duplicate-safe original retrieval and approval regression PASS");
    }
}
