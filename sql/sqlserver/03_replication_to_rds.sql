/* =====================================================================
   GlobalPartners - source database
   Step 3 of 3: transactional replication, on-prem SQL Server -> Amazon RDS

   Amazon RDS for SQL Server can only be a PUSH SUBSCRIBER. The on-prem
   server is the publisher AND the distributor, and its SQL Server Agent
   pushes the changes to RDS over the Site-to-Site VPN (port 1433).

   Before running:
   - SQL Server Agent is running on the on-prem server.
   - You are a sysadmin on the on-prem server.
   - The RDS instance exists (CloudFormation stack) and an EMPTY database
     named GlobalPartnersDB has been created on it:
         CREATE DATABASE GlobalPartnersDB;   -- run on RDS
   - The RDS endpoint resolves and port 1433 is reachable from on-prem.
   - Replace the <...> placeholders. Never commit real passwords.

   Run on the ON-PREM server:
       sqlcmd -S <onprem-server> -E -i 03_replication_to_rds.sql
   ===================================================================== */

USE master;
GO

/* 1. Make the on-prem server its own distributor */
DECLARE @dist_server SYSNAME = @@SERVERNAME;
IF NOT EXISTS (SELECT 1 FROM sys.servers WHERE is_distributor = 1)
BEGIN
    EXEC sp_adddistributor   @distributor = @dist_server, @password = N'<distributor-password>';
    EXEC sp_adddistributiondb @database = N'distribution', @security_mode = 1;
    EXEC sp_adddistpublisher @publisher = @dist_server, @distribution_db = N'distribution',
                             @security_mode = 1, @working_directory = N'C:\ReplData';
END
GO

/* 2. Enable the source database for transactional publishing */
EXEC sp_replicationdboption @dbname = N'GlobalPartnersDB', @optname = N'publish', @value = N'true';
GO

USE GlobalPartnersDB;
GO

/* 3. Publication with the three tables (articles) */
EXEC sp_addpublication
     @publication = N'pub_globalpartners',
     @status = N'active',
     @allow_push = N'true',
     @repl_freq = N'continuous',
     @independent_agent = N'true',
     @immediate_sync = N'true';

EXEC sp_addpublication_snapshot @publication = N'pub_globalpartners', @publisher_security_mode = 1;

EXEC sp_addarticle @publication = N'pub_globalpartners', @article = N'order_items',
     @source_owner = N'dbo', @source_object = N'order_items';
EXEC sp_addarticle @publication = N'pub_globalpartners', @article = N'order_item_options',
     @source_owner = N'dbo', @source_object = N'order_item_options';
EXEC sp_addarticle @publication = N'pub_globalpartners', @article = N'date_dim',
     @source_owner = N'dbo', @source_object = N'date_dim';
GO

/* 4. Push subscription to the RDS instance (SQL authentication) */
EXEC sp_addsubscription
     @publication = N'pub_globalpartners',
     @subscriber = N'<rds-endpoint>,1433',              -- e.g. gp-source.xxxx.us-east-1.rds.amazonaws.com,1433
     @destination_db = N'GlobalPartnersDB',
     @subscription_type = N'Push',
     @sync_type = N'automatic';

EXEC sp_addpushsubscription_agent
     @publication = N'pub_globalpartners',
     @subscriber = N'<rds-endpoint>,1433',
     @subscriber_db = N'GlobalPartnersDB',
     @subscriber_security_mode = 0,                     -- SQL login on RDS
     @subscriber_login = N'<rds-admin-user>',
     @subscriber_password = N'<rds-admin-password>';
GO

/* 5. Create the initial snapshot; the distribution agent then keeps RDS in sync */
EXEC sp_startpublication_snapshot @publication = N'pub_globalpartners';
GO

/* Check status in SSMS: Replication > Launch Replication Monitor */
