CREATE PROCEDURE [Config].[UpdateSourceWatermark]
    @SourceId          INT,
    @NewWatermarkValue VARCHAR(50)
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE Config.SourceRegistry
    SET WatermarkValue = @NewWatermarkValue,
        ModifiedDate   = GETUTCDATE()
    WHERE SourceId = @SourceId;
    
    PRINT 'Watermark successfully updated for SourceId ' + CAST(@SourceId AS VARCHAR(10));
END;
GO
