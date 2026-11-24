CREATE TABLE [Silver].[ErpInvoices] (
    [InvoiceId]        INT            NULL,
    [PatientId]        VARCHAR (8000) NULL,
    [ClaimId]          VARCHAR (8000) NULL,
    [GrossAmount]      DECIMAL (12, 2) NULL,
    [NetAmount]        DECIMAL (12, 2) NULL,
    [InvoiceStatus]    VARCHAR (8000) NULL,
    [CreatedDate]      DATETIME2 (6)  NULL,
    [ModifiedDate]     DATETIME2 (6)  NULL,
    [silver_loaded_at] DATETIME2 (0)  NULL
);
GO
