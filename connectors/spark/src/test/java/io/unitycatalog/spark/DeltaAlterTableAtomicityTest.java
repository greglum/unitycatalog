package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.util.List;
import java.util.stream.Collectors;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Checks that {@link UCSingleCatalog#alterTable} rejects mixed change groups that Delta would run
 * in separate commits, before any group is committed. Single-group changes are still forwarded to
 * Delta as-is, and {@code REPLACE COLUMNS} is allowed only when the delegate catalog's session has
 * safe replace enabled and every top-level column is dropped.
 */
public class DeltaAlterTableAtomicityTest extends BaseSparkIntegrationTest {

  private static final String TABLE = "alter_atomicity";
  private static final String FULL_NAME = CATALOG_NAME + "." + SCHEMA_NAME + "." + TABLE;
  private static final Identifier IDENT = Identifier.of(new String[] {SCHEMA_NAME}, TABLE);
  private static final String NESTED_TABLE = "alter_atomicity_nested";
  private static final String NESTED_FULL_NAME =
      CATALOG_NAME + "." + SCHEMA_NAME + "." + NESTED_TABLE;
  private static final Identifier NESTED_IDENT =
      Identifier.of(new String[] {SCHEMA_NAME}, NESTED_TABLE);
  private static final String REPLACE_COLUMNS_SAFE =
      "spark.databricks.delta.alter.replaceColumns.safe.enabled";

  private TableCatalog catalog;

  @BeforeEach
  public void createTable() {
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    sql("CREATE TABLE %s (i INT, s STRING) USING delta", FULL_NAME);
    catalog = (TableCatalog) session.sessionState().catalogManager().catalog(CATALOG_NAME);
  }

  @Test
  public void testMixedChangesAreRejectedWithoutPartialCommit() {
    TableChange appendOnly = TableChange.setProperty("delta.appendOnly", "true");
    // Each second change fails in Delta: STRING cannot become INT, and column `i` exists.
    assertRejectedWithoutChange(
        catalog,
        IDENT,
        FULL_NAME,
        "SetProperty, UpdateColumnType",
        appendOnly,
        TableChange.updateColumnType(new String[] {"s"}, DataTypes.IntegerType));
    assertRejectedWithoutChange(
        catalog,
        IDENT,
        FULL_NAME,
        "SetProperty, AddColumn",
        appendOnly,
        TableChange.addColumn(new String[] {"i"}, DataTypes.IntegerType));
  }

  @Test
  public void testReplaceColumnsRunsAtomicallyOnlyWhenDeltaReplacesInOneCommit() throws Exception {
    // Delta registers this key and defaults it to true; a misspelled key would read as unset.
    assertThat(session.conf().get(REPLACE_COLUMNS_SAFE)).isEqualTo("true");
    sql("ALTER TABLE %s REPLACE COLUMNS (i INT, s STRING, n INT)", FULL_NAME);
    assertThat(session.table(FULL_NAME).schema().fieldNames()).containsExactly("i", "s", "n");

    // Partial drop/add with safe replace on needs multiple commits; do not suggest enabling it.
    Throwable partialThrown =
        assertRejectedWithoutChange(
            catalog,
            IDENT,
            FULL_NAME,
            "REPLACE COLUMNS is applied in one commit only when every top-level column is dropped.",
            TableChange.deleteColumn(new String[] {"i"}, false),
            TableChange.addColumn(new String[] {"x"}, DataTypes.IntegerType));
    assertThat(partialThrown.getMessage()).doesNotContain(REPLACE_COLUMNS_SAFE + "=true");

    // A nested struct field delete does not drop the top-level struct column.
    sql("CREATE TABLE %s (i INT, st STRUCT<a: INT, b: STRING>) USING delta", NESTED_FULL_NAME);
    assertRejectedWithoutChange(
        catalog,
        NESTED_IDENT,
        NESTED_FULL_NAME,
        "REPLACE COLUMNS is applied in one commit only when every top-level column is dropped.",
        TableChange.deleteColumn(new String[] {"i"}, false),
        TableChange.deleteColumn(new String[] {"st", "a"}, false),
        TableChange.addColumn(new String[] {"x"}, DataTypes.IntegerType));

    // With no thread-local active session, the delegate's session still governs safe replace
    // for both enabled and disabled values.
    TableChange[] addMReplace = {
      TableChange.deleteColumn(new String[] {"i"}, false),
      TableChange.deleteColumn(new String[] {"s"}, false),
      TableChange.deleteColumn(new String[] {"n"}, false),
      TableChange.addColumn(new String[] {"i"}, DataTypes.IntegerType),
      TableChange.addColumn(new String[] {"s"}, DataTypes.StringType),
      TableChange.addColumn(new String[] {"n"}, DataTypes.IntegerType),
      TableChange.addColumn(new String[] {"m"}, DataTypes.IntegerType)
    };
    SparkSession.clearActiveSession();
    try {
      catalog.alterTable(IDENT, addMReplace);
    } finally {
      SparkSession.setActiveSession(session);
    }
    assertThat(session.table(FULL_NAME).schema().fieldNames()).containsExactly("i", "s", "n", "m");

    // With the setting off, Delta runs the drops and the adds as two separate commands.
    session.conf().set(REPLACE_COLUMNS_SAFE, "false");
    TableChange[] addPReplace = {
      TableChange.deleteColumn(new String[] {"i"}, false),
      TableChange.deleteColumn(new String[] {"s"}, false),
      TableChange.deleteColumn(new String[] {"n"}, false),
      TableChange.deleteColumn(new String[] {"m"}, false),
      TableChange.addColumn(new String[] {"i"}, DataTypes.IntegerType),
      TableChange.addColumn(new String[] {"s"}, DataTypes.StringType),
      TableChange.addColumn(new String[] {"n"}, DataTypes.IntegerType),
      TableChange.addColumn(new String[] {"m"}, DataTypes.IntegerType),
      TableChange.addColumn(new String[] {"p"}, DataTypes.IntegerType)
    };
    assertRejectedWithoutChange(
        catalog, IDENT, FULL_NAME, REPLACE_COLUMNS_SAFE + "=true", addPReplace);

    SparkSession.clearActiveSession();
    try {
      assertRejectedWithoutChange(
          catalog, IDENT, FULL_NAME, REPLACE_COLUMNS_SAFE + "=true", addPReplace);
    } finally {
      SparkSession.setActiveSession(session);
    }

    // Two sessions with opposite flag values: each catalog must read its own delegate's session,
    // not whichever session happens to be active on the thread.
    SparkSession otherSession = session.newSession();
    otherSession.conf().set(REPLACE_COLUMNS_SAFE, "true");
    TableCatalog otherCatalog;
    SparkSession.setActiveSession(otherSession);
    try {
      otherCatalog =
          (TableCatalog) otherSession.sessionState().catalogManager().catalog(CATALOG_NAME);

      // Active session (otherSession) has safe replace true, but catalog's delegate session has it
      // false.
      assertRejectedWithoutChange(
          catalog, IDENT, FULL_NAME, REPLACE_COLUMNS_SAFE + "=true", addPReplace);

      // Active session (session) has safe replace false, but otherCatalog's delegate session has it
      // true.
      SparkSession.setActiveSession(session);
      otherCatalog.alterTable(IDENT, addPReplace);
    } finally {
      SparkSession.setActiveSession(session);
    }
    assertThat(session.table(FULL_NAME).schema().fieldNames())
        .containsExactly("i", "s", "n", "m", "p");
  }

  /** Asserts the call is rejected and leaves the table's properties and schema as they were. */
  private Throwable assertRejectedWithoutChange(
      TableCatalog targetCatalog,
      Identifier targetIdent,
      String targetFullName,
      String expectedMessagePart,
      TableChange... changes) {
    StructType schemaBefore = session.table(targetFullName).schema();
    List<String> propertiesBefore = tableProperties(targetFullName);

    Throwable thrown = catchThrowable(() -> targetCatalog.alterTable(targetIdent, changes));

    // Check the table first, so a partial commit is what a failure reports.
    assertThat(tableProperties(targetFullName)).isEqualTo(propertiesBefore);
    assertThat(session.table(targetFullName).schema()).isEqualTo(schemaBefore);
    assertThat(thrown)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Apply each kind in its own ALTER TABLE.")
        .hasMessageContaining(expectedMessagePart);
    return thrown;
  }

  private List<String> tableProperties(String targetFullName) {
    return sql("SHOW TBLPROPERTIES %s", targetFullName).stream()
        .map(row -> row.getString(0) + "=" + row.getString(1))
        .collect(Collectors.toList());
  }
}
