CREATE TABLE [ERP].[Invoices] (
    [InvoiceId]     INT            IDENTITY (1, 1) NOT NULL,
    [PatientId]     VARCHAR (50)   NOT NULL,
    [ClaimId]       VARCHAR (50)   NOT NULL,
    [GrossAmount]   DECIMAL (12, 2) NOT NULL,
    [NetAmount]     DECIMAL (12, 2) NOT NULL,
    [InvoiceStatus] VARCHAR (30)   NOT NULL,
    [CreatedDate]   DATETIME2 (7)  DEFAULT (getutcdate()) NULL,
    [ModifiedDate]  DATETIME2 (7)  NOT NULL,
    PRIMARY KEY CLUSTERED ([InvoiceId] ASC)
);
GO
