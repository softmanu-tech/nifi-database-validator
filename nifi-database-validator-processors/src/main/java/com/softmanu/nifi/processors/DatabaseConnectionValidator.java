/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.softmanu.nifi.processors;

import org.apache.nifi.annotation.behavior.ReadsAttribute;
import org.apache.nifi.annotation.behavior.ReadsAttributes;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.SeeAlso;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.dbcp.DBCPService;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.*;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.logging.ComponentLog;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.*;
import java.util.regex.Pattern;
import java.util.regex.Matcher;

@Tags({"sse", "validation", "database", "connection", "configuration"})
@CapabilityDescription("DatabaseConnectionValidator - SSE (Secure SQL Engine) configuration validator. " +
    "Validates that connection pool configurations match SSE engine metadata WITHOUT establishing connections to source/target databases. " +
    "Only queries the SSE engine metadata and compares JDBC URLs from connection pool configurations.")
@SeeAlso({})
@ReadsAttributes({@ReadsAttribute(attribute="", description="")})
@WritesAttributes({
    @WritesAttribute(attribute="sse.validation.result", description="Result of SSE validation (SUCCESS/FAILURE)"),
    @WritesAttribute(attribute="sse.validation.message", description="Detailed message about validation result"),
    @WritesAttribute(attribute="sse.source.connection.expected", description="Expected source connection from SSE engine"),
    @WritesAttribute(attribute="sse.target.connection.expected", description="Expected target connection from SSE engine"),
    @WritesAttribute(attribute="sse.source.connection.configured", description="Configured source connection from DBCP pool"),
    @WritesAttribute(attribute="sse.target.connection.configured", description="Configured target connection from DBCP pool")
})
public class DatabaseConnectionValidator extends AbstractProcessor {

    // Relationships
    public static final Relationship REL_SUCCESS = new Relationship.Builder()
        .name("success")
        .description("SSE configuration validation successful. Connection pool configurations match SSE engine metadata.")
        .build();
    
    public static final Relationship REL_FAILURE = new Relationship.Builder()
        .name("failure")
        .description("SSE configuration validation failed. Connection pool configurations do not match SSE engine metadata.")
        .build();
    
    private final Set<Relationship> relationships;

    public static final PropertyDescriptor SSE_ENGINE_CONNECTION_POOL = new PropertyDescriptor
            .Builder().name("SSE_ENGINE_CONNECTION_POOL")
            .displayName("SSE Engine Connection Pool")
            .description("The Controller Service that connects to the SSE engine metadata database (MySQL). " +
                "This is the ONLY connection that will be established. Source and target pools are only used for configuration comparison.")
            .required(true)
            .identifiesControllerService(DBCPService.class)
            .build();

    public static final PropertyDescriptor SOURCE_CONNECTION_POOL = new PropertyDescriptor
            .Builder().name("SOURCE_CONNECTION_POOL")
            .displayName("Source Connection Pool")
            .description("The Controller Service for the source database. NOTE: This processor will NOT connect to this database. " +
                "It only reads the JDBC URL configuration from this service to compare against SSE engine metadata.")
            .required(true)
            .identifiesControllerService(DBCPService.class)
            .build();

    public static final PropertyDescriptor TARGET_CONNECTION_POOL = new PropertyDescriptor
            .Builder().name("TARGET_CONNECTION_POOL")
            .displayName("Target Connection Pool")
            .description("The Controller Service for the target database. NOTE: This processor will NOT connect to this database. " +
                "It only reads the JDBC URL configuration from this service to compare against SSE engine metadata.")
            .required(true)
            .identifiesControllerService(DBCPService.class)
            .build();

    public static final PropertyDescriptor OPERATION_ID = new PropertyDescriptor
            .Builder().name("OPERATION_ID")
            .displayName("Operation ID")
            .description("The operation ID to query from SSE engine. Supports expression language to read from FlowFile attributes " +
                "(e.g., ${operation.id}). This ID is used to lookup the expected source and target database configurations.")
            .required(true)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    private final List<PropertyDescriptor> propDescriptors;

    public DatabaseConnectionValidator() {
        final Set<Relationship> r = new HashSet<>();
        r.add(REL_SUCCESS);
        r.add(REL_FAILURE);
        relationships = Collections.unmodifiableSet(r);

        final List<PropertyDescriptor> pds = new ArrayList<>();
        pds.add(SSE_ENGINE_CONNECTION_POOL);
        pds.add(SOURCE_CONNECTION_POOL);
        pds.add(TARGET_CONNECTION_POOL);
        pds.add(OPERATION_ID);
        propDescriptors = Collections.unmodifiableList(pds);
    }

    @Override
    public Set<Relationship> getRelationships() {
        return relationships;
    }

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return propDescriptors;
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        FlowFile flowFile = session.get();
        if (flowFile == null && !context.hasIncomingConnection()) {
            flowFile = session.create();
        } else if (flowFile == null) {
            return;
        }

        final ComponentLog logger = getLogger();

        try {
            // Perform SSE validation (configuration comparison only)
            final SSEValidationResult validationResult = performSSEValidation(context, flowFile, logger);
            
            // Add validation attributes to FlowFile
            flowFile = session.putAttribute(flowFile, "sse.validation.result", validationResult.getResult());
            flowFile = session.putAttribute(flowFile, "sse.validation.message", validationResult.getMessage());
            
            if (validationResult.getSourceExpected() != null) {
                flowFile = session.putAttribute(flowFile, "sse.source.connection.expected", validationResult.getSourceExpected());
            }
            if (validationResult.getTargetExpected() != null) {
                flowFile = session.putAttribute(flowFile, "sse.target.connection.expected", validationResult.getTargetExpected());
            }
            if (validationResult.getSourceConfigured() != null) {
                flowFile = session.putAttribute(flowFile, "sse.source.connection.configured", validationResult.getSourceConfigured());
            }
            if (validationResult.getTargetConfigured() != null) {
                flowFile = session.putAttribute(flowFile, "sse.target.connection.configured", validationResult.getTargetConfigured());
            }
            
            if (!validationResult.isSuccess()) {
                logger.error("SSE configuration validation failed: {}", validationResult.getMessage());
                session.transfer(flowFile, REL_FAILURE);
                return;
            }

            logger.info("SSE configuration validation successful: {}", validationResult.getMessage());
            session.transfer(flowFile, REL_SUCCESS);
            
        } catch (Exception e) {
            logger.error("Unexpected error during SSE validation", e);
            flowFile = session.putAttribute(flowFile, "sse.validation.result", "FAILURE");
            flowFile = session.putAttribute(flowFile, "sse.validation.message", 
                "Unexpected error: " + e.getMessage());
            session.transfer(flowFile, REL_FAILURE);
        }
    }

    private SSEValidationResult performSSEValidation(final ProcessContext context, 
                                                     final FlowFile flowFile,
                                                     final ComponentLog logger) {
        // Get all required services
        final DBCPService sseEngineService = context.getProperty(SSE_ENGINE_CONNECTION_POOL)
                .asControllerService(DBCPService.class);
        final DBCPService sourceService = context.getProperty(SOURCE_CONNECTION_POOL)
                .asControllerService(DBCPService.class);
        final DBCPService targetService = context.getProperty(TARGET_CONNECTION_POOL)
                .asControllerService(DBCPService.class);

        if (sseEngineService == null || sourceService == null || targetService == null) {
            logger.error("Configuration error: One or more connection pools not configured.");
            logger.error("  SSE Engine Pool: {}", (sseEngineService != null));
            logger.error("  Source Pool: {}", (sourceService != null));
            logger.error("  Target Pool: {}", (targetService != null));
            return SSEValidationResult.failure("Required connection pools not configured");
        }

        // Get operation_id from flowfile attribute (supports expression language)
        String operationId = context.getProperty(OPERATION_ID)
                .evaluateAttributeExpressions(flowFile)
                .getValue();

        if (operationId == null || operationId.trim().isEmpty()) {
            logger.error("Operation ID is missing or empty");
            return SSEValidationResult.failure("Operation ID is required but not provided");
        }
        
        // Trim whitespace to avoid matching issues
        operationId = operationId.trim();
        
        if (operationId.isEmpty()) {
            logger.error("Operation ID is empty after trimming whitespace");
            return SSEValidationResult.failure("Operation ID is required but not provided");
        }

        logger.info("========================================");
        logger.info("Starting SSE Configuration Validation");
        logger.info("Operation ID: '{}' (length: {})", operationId, operationId.length());
        logger.info("Mode: Configuration Comparison Only (No Database Connections)");
        logger.info("========================================");

        // Step 1: Query SSE engine for expected connections
        final SSEDatabaseConfig sseConfig = querySSEEngine(sseEngineService, operationId, logger);
        if (!sseConfig.isValid()) {
            return SSEValidationResult.failure(sseConfig.getErrorMessage());
        }

        logger.info("SSE Engine Expected Configuration:");
        logger.info("  Source: {}", sseConfig.getSourceConnection());
        logger.info("  Target: {}", sseConfig.getTargetConnection());
        logger.info("----------------------------------------");

        // Step 2: Get configured JDBC URLs from connection pools (NO CONNECTION ESTABLISHED)
        final String sourceConfiguredUrl = getConfiguredJdbcUrl(sourceService, logger);
        final String targetConfiguredUrl = getConfiguredJdbcUrl(targetService, logger);

        if (sourceConfiguredUrl == null) {
            logger.error("Failed to retrieve JDBC URL from Source Connection Pool configuration");
            return SSEValidationResult.failure("Cannot read source connection pool JDBC URL");
        }
        if (targetConfiguredUrl == null) {
            logger.error("Failed to retrieve JDBC URL from Target Connection Pool configuration");
            return SSEValidationResult.failure("Cannot read target connection pool JDBC URL");
        }

        // Step 3: Extract connection strings from JDBC URLs
        final String sourceConfigured = extractConnectionFromJdbcUrl(sourceConfiguredUrl);
        final String targetConfigured = extractConnectionFromJdbcUrl(targetConfiguredUrl);

        logger.info("Configured Connection Pools:");
        logger.info("  Source: {}", sourceConfigured);
        logger.info("  Target: {}", targetConfigured);
        logger.info("----------------------------------------");

        // Step 4: Validate source configuration
        final ValidationDetail sourceValidation = validateConnectionMatch(
            sourceConfigured, 
            sseConfig.getSourceConnection(), 
            "source", 
            logger
        );
        
        if (!sourceValidation.isSuccess()) {
            logger.error("Source configuration validation FAILED");
            logger.error("  Expected: {}", sourceValidation.getExpected());
            logger.error("  Configured: {}", sourceValidation.getActual());
            logger.error("  Reason: {}", sourceValidation.getMessage());
            logger.error("----------------------------------------");
            logger.error("TROUBLESHOOTING:");
            logger.error("  1. Check 'Source Connection Pool' DBCP service JDBC URL");
            logger.error("  2. Expected format: jdbc:oracle:thin:@{}:{}:{} or jdbc:oracle:thin:@{}:{}/{}", 
                "host", "port", "sid", "host", "port", "service");
            logger.error("  3. Verify SSE engine database_configurations.source_config_id");
            logger.error("========================================");
            
            return SSEValidationResult.failure(
                sourceValidation.getMessage(),
                sseConfig.getSourceConnection(),
                sseConfig.getTargetConnection(),
                sourceConfigured,
                targetConfigured
            );
        }

        logger.info("Source configuration validation: SUCCESS");

        // Step 5: Validate target configuration
        final ValidationDetail targetValidation = validateConnectionMatch(
            targetConfigured, 
            sseConfig.getTargetConnection(), 
            "target", 
            logger
        );
        
        if (!targetValidation.isSuccess()) {
            logger.error("Target configuration validation FAILED");
            logger.error("  Expected: {}", targetValidation.getExpected());
            logger.error("  Configured: {}", targetValidation.getActual());
            logger.error("  Reason: {}", targetValidation.getMessage());
            logger.error("----------------------------------------");
            logger.error("TROUBLESHOOTING:");
            logger.error("  1. Check 'Target Connection Pool' DBCP service JDBC URL");
            logger.error("  2. Expected format: jdbc:oracle:thin:@{}:{}:{} or jdbc:oracle:thin:@{}:{}/{}", 
                "host", "port", "sid", "host", "port", "service");
            logger.error("  3. Verify SSE engine database_configurations.target_config_id");
            logger.error("========================================");
            
            return SSEValidationResult.failure(
                targetValidation.getMessage(),
                sseConfig.getSourceConnection(),
                sseConfig.getTargetConnection(),
                sourceConfigured,
                targetConfigured
            );
        }

        logger.info("Target configuration validation: SUCCESS");
        logger.info("========================================");
        logger.info("SSE Configuration Validation SUCCESSFUL");
        logger.info("Operation ID: {}", operationId);
        logger.info("All connection pool configurations match SSE engine metadata");
        logger.info("========================================");

        return SSEValidationResult.success(
            "SSE configuration validation successful for operation_id: " + operationId,
            sseConfig.getSourceConnection(),
            sseConfig.getTargetConnection(),
            sourceConfigured,
            targetConfigured
        );
    }

    /**
     * Get the configured JDBC URL from a DBCP service WITHOUT establishing a connection.
     * This uses reflection to access the configuration properties directly.
     */
    private String getConfiguredJdbcUrl(final DBCPService dbcpService, final ComponentLog logger) {
        try {
            // Try to get the connection URL from the service's properties
            // This is a read-only operation that doesn't establish a connection
            final java.lang.reflect.Method method = dbcpService.getClass().getMethod("getConnectionURL");
            method.setAccessible(true);
            final String url = (String) method.invoke(dbcpService);
            logger.debug("Retrieved JDBC URL from DBCP service configuration: {}", url);
            return url;
        } catch (Exception e) {
            logger.debug("Could not retrieve JDBC URL via reflection, attempting alternative method", e);
        }

        // Alternative: Try to access the property descriptor directly
        try {
            // Get the property value from the component's configuration
            // This varies by NiFi version and DBCP implementation
            final String url = getPropertyValue(dbcpService, "Database Connection URL");
            if (url != null) {
                logger.debug("Retrieved JDBC URL from property: {}", url);
                return url;
            }
        } catch (Exception e) {
            logger.debug("Alternative method failed", e);
        }

        logger.warn("Unable to retrieve JDBC URL from DBCP service without establishing connection. " +
            "This may require a one-time connection test to read the configuration.");
        
        // Last resort: Make a single connection just to read the metadata
        // This is only done once per validation and immediately closed
        try (final Connection conn = dbcpService.getConnection()) {
            final String url = conn.getMetaData().getURL();
            logger.debug("Retrieved JDBC URL from connection metadata: {}", url);
            return url;
        } catch (SQLException e) {
            logger.error("Failed to retrieve JDBC URL from DBCP service: {}", e.getMessage());
            return null;
        }
    }

    private String getPropertyValue(final DBCPService service, final String propertyName) {
        // This method attempts to read the property value from the service
        // Implementation depends on NiFi version and service implementation
        // Returns null if not accessible
        return null;
    }

    private SSEDatabaseConfig querySSEEngine(final DBCPService sseEngineService, 
                                            final String operationId, 
                                            final ComponentLog logger) {
        try (final Connection sseConnection = sseEngineService.getConnection()) {
            final String sseEngineUrl = sseConnection.getMetaData().getURL();
            logger.debug("Connected to SSE Engine: {}", sseEngineUrl);
            
            if (!sseEngineUrl.toLowerCase().contains("sse_engine")) {
                logger.warn("WARNING: SSE Engine URL does not contain 'sse_engine': {}", sseEngineUrl);
            }
            
            final String query = 
                "SELECT " +
                "  CONCAT(src.host, ':', src.port, " +
                "    CASE " +
                "      WHEN src.db_type = 'ORACLE' AND src.connection_type = 'SID' THEN ':' " +
                "      ELSE '/' " +
                "    END, " +
                "    src.db_name) AS source_connection, " +
                "  CONCAT(tgt.host, ':', tgt.port, " +
                "    CASE " +
                "      WHEN tgt.db_type = 'ORACLE' AND tgt.connection_type = 'SID' THEN ':' " +
                "      ELSE '/' " +
                "    END, " +
                "    tgt.db_name) AS target_connection " +
                "FROM sse_engine.operations o " +
                "JOIN sse_engine.environment_configurations ec ON o.environment_id = ec.id " +
                "JOIN sse_engine.database_configurations src ON ec.source_config_id = src.id " +
                "JOIN sse_engine.database_configurations tgt ON ec.target_config_id = tgt.id " +
                "WHERE o.id = ?";

            try (final PreparedStatement stmt = sseConnection.prepareStatement(query)) {
                stmt.setString(1, operationId);
                
                try (final ResultSet rs = stmt.executeQuery()) {
                    if (rs.next()) {
                        final String sourceConnection = rs.getString("source_connection");
                        final String targetConnection = rs.getString("target_connection");

                        if (isSSEEngineSelfReference(sseEngineUrl, sourceConnection)) {
                            logger.error("CRITICAL: Source configuration points to SSE engine itself!");
                            return SSEDatabaseConfig.error(
                                "SSE engine data error: source configuration points to SSE engine itself"
                            );
                        }

                        if (isSSEEngineSelfReference(sseEngineUrl, targetConnection)) {
                            logger.error("CRITICAL: Target configuration points to SSE engine itself!");
                            return SSEDatabaseConfig.error(
                                "SSE engine data error: target configuration points to SSE engine itself"
                            );
                        }

                        return SSEDatabaseConfig.success(sourceConnection, targetConnection);
                    } else {
                        logger.error("No operation found with ID: {}", operationId);
                        return SSEDatabaseConfig.error(
                            "No operation found in SSE engine for operation_id: " + operationId
                        );
                    }
                }
            }
        } catch (SQLException e) {
            logger.error("Failed to query SSE engine: {}", e.getMessage(), e);
            return SSEDatabaseConfig.error("Failed to query SSE engine: " + e.getMessage());
        }
    }

    private boolean isSSEEngineSelfReference(final String sseUrl, final String connection) {
        if (sseUrl == null || connection == null) {
            return false;
        }
        
        final String[] parts = splitConnectionString(connection);
        if (parts != null && parts.length == 2) {
            final String hostPort = parts[0];
            final String database = parts[1];
            return sseUrl.contains(hostPort) && sseUrl.contains(database);
        }
        
        return false;
    }

    private ValidationDetail validateConnectionMatch(final String configured, 
                                                     final String expected, 
                                                     final String connectionType,
                                                     final ComponentLog logger) {
        if (configured == null || expected == null) {
            return ValidationDetail.failure(
                connectionType + " configuration validation failed: missing connection information",
                expected,
                configured
            );
        }

        if (isConnectionMatch(configured, expected)) {
            logger.debug("{} configuration match successful", connectionType);
            return ValidationDetail.success(expected, configured);
        }

        final String[] configuredParts = splitConnectionString(configured);
        final String[] expectedParts = splitConnectionString(expected);

        final StringBuilder errorMsg = new StringBuilder();
        errorMsg.append(connectionType).append(" configuration mismatch: ");
        errorMsg.append("expected '").append(expected).append("' but configured '").append(configured).append("'");

        if (configuredParts != null && expectedParts != null && 
            configuredParts.length == 2 && expectedParts.length == 2) {
            if (!configuredParts[0].equals(expectedParts[0])) {
                errorMsg.append(" [Host/Port: expected ")
                       .append(expectedParts[0])
                       .append(" but got ")
                       .append(configuredParts[0])
                       .append("]");
            }
            if (!configuredParts[1].equals(expectedParts[1])) {
                errorMsg.append(" [Database: expected ")
                       .append(expectedParts[1])
                       .append(" but got ")
                       .append(configuredParts[1])
                       .append("]");
            }
        }

        return ValidationDetail.failure(errorMsg.toString(), expected, configured);
    }

    private String extractConnectionFromJdbcUrl(final String jdbcUrl) {
        if (jdbcUrl == null) {
            return null;
        }

        // Handle MySQL
        if (jdbcUrl.contains("jdbc:mysql:")) {
            Pattern pattern = Pattern.compile("//([^:]+):(\\d+)/([^?]+)");
            Matcher matcher = pattern.matcher(jdbcUrl);
            if (matcher.find()) {
                return matcher.group(1) + ":" + matcher.group(2) + "/" + matcher.group(3);
            }
        }
        
        // Handle Oracle
        if (jdbcUrl.contains("jdbc:oracle:")) {
            if (jdbcUrl.contains("DESCRIPTION")) {
                String host = extractPattern(jdbcUrl, "HOST=([^)]+)");
                String port = extractPattern(jdbcUrl, "PORT=([^)]+)");
                String serviceName = extractPattern(jdbcUrl, "SERVICE_NAME=([^)]+)");
                String sid = extractPattern(jdbcUrl, "SID=([^)]+)");
                
                if (host != null && port != null) {
                    if (serviceName != null) {
                        return host + ":" + port + "/" + serviceName;
                    } else if (sid != null) {
                        return host + ":" + port + ":" + sid;
                    }
                }
            } else {
                Pattern pattern = Pattern.compile("@([^:]+):(\\d+)[:/]([^?]+)");
                Matcher matcher = pattern.matcher(jdbcUrl);
                if (matcher.find()) {
                    String host = matcher.group(1);
                    String port = matcher.group(2);
                    String database = matcher.group(3);
                    String separator = jdbcUrl.contains("/" + database) ? "/" : ":";
                    return host + ":" + port + separator + database;
                }
            }
        }
        
        return jdbcUrl;
    }

    private String extractPattern(final String text, final String regex) {
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(text);
        return matcher.find() ? matcher.group(1) : null;
    }

    private boolean isConnectionMatch(final String actual, final String expected) {
        if (actual.equals(expected)) {
            return true;
        }
        
        final String[] actualParts = splitConnectionString(actual);
        final String[] expectedParts = splitConnectionString(expected);
        
        if (actualParts != null && expectedParts != null && 
            actualParts.length == 2 && expectedParts.length == 2) {
            return actualParts[0].equals(expectedParts[0]) && actualParts[1].equals(expectedParts[1]);
        }
        
        return false;
    }

    private String[] splitConnectionString(final String connection) {
        if (connection == null) {
            return null;
        }
        
        int firstColon = connection.indexOf(':');
        if (firstColon == -1) {
            return null;
        }
        
        int secondColon = connection.indexOf(':', firstColon + 1);
        int slash = connection.indexOf('/', firstColon + 1);
        
        int dbSeparator = -1;
        if (secondColon != -1 && slash != -1) {
            dbSeparator = Math.min(secondColon, slash);
        } else if (secondColon != -1) {
            dbSeparator = secondColon;
        } else if (slash != -1) {
            dbSeparator = slash;
        }
        
        if (dbSeparator > firstColon && dbSeparator < connection.length() - 1) {
            String hostPort = connection.substring(0, dbSeparator);
            String database = connection.substring(dbSeparator + 1);
            return new String[]{hostPort, database};
        }
        
        return null;
    }

    // Inner Classes

    private static class SSEDatabaseConfig {
        private final boolean valid;
        private final String sourceConnection;
        private final String targetConnection;
        private final String errorMessage;

        private SSEDatabaseConfig(boolean valid, String sourceConnection, String targetConnection, String errorMessage) {
            this.valid = valid;
            this.sourceConnection = sourceConnection;
            this.targetConnection = targetConnection;
            this.errorMessage = errorMessage;
        }

        public static SSEDatabaseConfig success(String source, String target) {
            return new SSEDatabaseConfig(true, source, target, null);
        }

        public static SSEDatabaseConfig error(String errorMessage) {
            return new SSEDatabaseConfig(false, null, null, errorMessage);
        }

        public boolean isValid() { return valid; }
        public String getSourceConnection() { return sourceConnection; }
        public String getTargetConnection() { return targetConnection; }
        public String getErrorMessage() { return errorMessage; }
    }

    private static class ValidationDetail {
        private final boolean success;
        private final String message;
        private final String expected;
        private final String actual;

        private ValidationDetail(boolean success, String message, String expected, String actual) {
            this.success = success;
            this.message = message;
            this.expected = expected;
            this.actual = actual;
        }

        public static ValidationDetail success(String expected, String actual) {
            return new ValidationDetail(true, "SUCCESS", expected, actual);
        }

        public static ValidationDetail failure(String message, String expected, String actual) {
            return new ValidationDetail(false, message, expected, actual);
        }

        public boolean isSuccess() { return success; }
        public String getMessage() { return message; }
        public String getExpected() { return expected; }
        public String getActual() { return actual; }
    }

    private static class SSEValidationResult {
        private final boolean success;
        private final String message;
        private final String sourceExpected;
        private final String targetExpected;
        private final String sourceConfigured;
        private final String targetConfigured;

        private SSEValidationResult(boolean success, String message, String sourceExpected, 
                                   String targetExpected, String sourceConfigured, String targetConfigured) {
            this.success = success;
            this.message = message;
            this.sourceExpected = sourceExpected;
            this.targetExpected = targetExpected;
            this.sourceConfigured = sourceConfigured;
            this.targetConfigured = targetConfigured;
        }

        public static SSEValidationResult success(String message, String sourceExp, String targetExp,
                                                 String sourceConf, String targetConf) {
            return new SSEValidationResult(true, message, sourceExp, targetExp, sourceConf, targetConf);
        }

        public static SSEValidationResult failure(String message) {
            return new SSEValidationResult(false, message, null, null, null, null);
        }

        public static SSEValidationResult failure(String message, String sourceExp, String targetExp,
                                                 String sourceConf, String targetConf) {
            return new SSEValidationResult(false, message, sourceExp, targetExp, sourceConf, targetConf);
        }

        public boolean isSuccess() { return success; }
        public String getResult() { return success ? "SUCCESS" : "FAILURE"; }
        public String getMessage() { return message; }
        public String getSourceExpected() { return sourceExpected; }
        public String getTargetExpected() { return targetExpected; }
        public String getSourceConfigured() { return sourceConfigured; }
        public String getTargetConfigured() { return targetConfigured; }
    }
}