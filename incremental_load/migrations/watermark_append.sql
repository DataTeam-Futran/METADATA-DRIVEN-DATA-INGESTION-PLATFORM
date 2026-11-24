-- Run in the target SQL Server database for each dynamically discovered table.
-- The orchestration code creates and alters tables; this script documents
-- the required physical watermark and versioned-key shape.

/*
ALTER TABLE [target_schema].[target_table]
ADD [Last_Modified_Date] DATETIME2(7)
    NOT NULL
    CONSTRAINT [DF_target_Last_Modified_Date] DEFAULT (SYSUTCDATETIME());

ALTER TABLE [target_schema].[target_table]
DROP CONSTRAINT [existing_business_key_constraint];

ALTER TABLE [target_schema].[target_table]
ADD CONSTRAINT [PK_target_Last_Modified_Date]
PRIMARY KEY ([business_key_columns], [Last_Modified_Date]);
*/
