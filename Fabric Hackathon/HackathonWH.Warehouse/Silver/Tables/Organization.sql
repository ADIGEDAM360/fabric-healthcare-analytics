CREATE TABLE [Silver].[Organization] (
    [org_sk]               VARCHAR (64)   NULL,
    [org_id]               VARCHAR (8000) NULL,
    [org_name]             VARCHAR (8000) NULL,
    [org_alias]            VARCHAR (8000) NULL,
    [is_active]            BIT            NULL,
    [type_display]         VARCHAR (8000) NULL,
    [address_city]         VARCHAR (8000) NULL,
    [address_state]        VARCHAR (8000) NULL,
    [address_postalcode]   VARCHAR (8000) NULL,
    [telecom_value]        VARCHAR (8000) NULL,
    [parent_org_id]        VARCHAR (8000) NULL,
    [parent_org_display]   VARCHAR (8000) NULL,
    [effective_start_date] DATETIME2 (0)  NULL,
    [effective_end_date]   DATETIME2 (0)  NULL,
    [is_current]           INT            NOT NULL,
    [meta_lastupdated]     DATETIME2 (0)  NULL,
    [Silver_loaded_at]     DATETIME2 (0)  NULL
);
GO
