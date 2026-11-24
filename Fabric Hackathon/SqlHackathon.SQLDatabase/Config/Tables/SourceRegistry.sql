CREATE TABLE [Config].[SourceRegistry] (
    [SourceId]            INT           IDENTITY (1, 1) NOT NULL,
    [SourceName]          VARCHAR (100) NOT NULL,
    [SourceType]          VARCHAR (50)  NOT NULL,
    [SourceEndpointOrSql] VARCHAR (MAX) NOT NULL,
    [DestinationPath]     VARCHAR (255) NOT NULL,
    [FileFormat]          VARCHAR (20)  NOT NULL,
    [WatermarkColumn]     VARCHAR (50)  NULL,
    [WatermarkValue]      VARCHAR (50)  NULL,
    [IsActive]            BIT           DEFAULT ((1)) NULL,
    [CreatedDate]         DATETIME2 (7) DEFAULT (getutcdate()) NULL,
    [ModifiedDate]        DATETIME2 (7) DEFAULT (getutcdate()) NULL,
    PRIMARY KEY CLUSTERED ([SourceId] ASC)
);
GO
