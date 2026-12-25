/*
 * Copyright (2026) The Unity Catalog Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.unitycatalog.spark

import scala.util.control.NonFatal

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{TableCatalog, TableChange}

/**
 * Rejects mixed change groups that Delta would execute separately. The Delta catalog commits each
 * group of changes on its own (properties, location, added columns, and so on), so a group that
 * fails would leave the groups before it applied. A single group (such as property updates or
 * column edits) is still forwarded as-is, even when Delta performs multi-step work within it. The
 * one mixed call Delta commits at once is REPLACE COLUMNS: it drops every top-level column and
 * adds the new ones when safe replace is enabled on the delegate catalog's SparkSession.
 */
private[spark] object AlterTableAtomicity {

  private val ReplaceColumnsSafeKey = "spark.databricks.delta.alter.replaceColumns.safe.enabled"

  /**
   * Returns the `SparkSession` captured by `delegate` (such as `AbstractDeltaCatalog.spark`), or
   * `None` when the delegate does not expose one or reading it fails.
   */
  def delegateSession(delegate: TableCatalog): Option[SparkSession] = {
    if (delegate == null) return None
    try {
      // DeltaCatalog extends AbstractDeltaCatalog, which captures `val spark = SparkSession.active`
      // at construction time and reads REPLACE COLUMNS config from that session.
      delegate.getClass.getMethod("spark").invoke(delegate) match {
        case session: SparkSession => Some(session)
        case _ => None
      }
    } catch {
      case NonFatal(_) => None
    }
  }

  /**
   * Rejects changes that Delta would apply in more than one commit.
   *
   * @param changes the changes of one `alterTable` call
   * @param tableColumnNames the table's top-level column names, read only for a column replace
   * @param delegateSession the SparkSession captured by the delegate catalog, or `None` if it
   *   cannot be verified (in which case drop-and-add calls fail closed)
   * @throws UnsupportedOperationException when the changes mix groups
   */
  def validateAtomicTableChanges(
      changes: Array[TableChange],
      tableColumnNames: => Array[String],
      delegateSession: Option[SparkSession]): Unit = {
    if (changes.length <= 1) return
    val groups = changes.map(changeGroup).toSet
    if (groups.size == 1) return
    val isDropAndAdd = groups == Set("delete_column", "add_column")
    val replaceHint =
      if (!isDropAndAdd) {
        ""
      } else {
        isReplaceColumnsSafeEnabled(delegateSession) match {
          case None =>
            s" Could not verify $ReplaceColumnsSafeKey on the delegate catalog's SparkSession."
          case Some(false) =>
            s" For REPLACE COLUMNS, set $ReplaceColumnsSafeKey=true."
          case Some(true) if dropsAllTopLevelColumns(changes, tableColumnNames) =>
            return
          case Some(true) =>
            " REPLACE COLUMNS is applied in one commit only when every top-level column is dropped."
        }
      }
    val kinds = changes.map(changeKindName).distinct.mkString(", ")
    throw new UnsupportedOperationException(
      s"Cannot apply $kinds in one ALTER TABLE: Delta commits each kind of change separately, " +
        "so a failure could leave the table partly changed. " +
        s"Apply each kind in its own ALTER TABLE.$replaceHint")
  }

  private def changeKindName(change: TableChange): String = change match {
    case sp: TableChange.SetProperty if sp.property() == TableCatalog.PROP_LOCATION =>
      "SetProperty(location)"
    case other => other.getClass.getSimpleName
  }

  private def changeGroup(change: TableChange): Any = change match {
    // AddColumn and DeleteColumn are also ColumnChanges, so they are matched first.
    case _: TableChange.AddColumn => "add_column"
    case _: TableChange.DeleteColumn => "delete_column"
    case sp: TableChange.SetProperty if sp.property() == TableCatalog.PROP_LOCATION =>
      "set_location"
    case _: TableChange.SetProperty => "set_property"
    case _: TableChange.RemoveProperty => "remove_property"
    case _: TableChange.ColumnChange => "column_change"
    // Delta commits any other change on its own, so each one is a group of its own.
    case _ => new Object
  }

  private def isReplaceColumnsSafeEnabled(
      delegateSession: Option[SparkSession]): Option[Boolean] =
    delegateSession.flatMap { session =>
      try {
        Some(session.sessionState.conf.getConfString(ReplaceColumnsSafeKey, "true").toBoolean)
      } catch {
        case NonFatal(_) => None
      }
    }

  /**
   * True when every top-level column of the table is dropped, which is what Delta requires to
   * apply REPLACE COLUMNS in one commit when safe replace is enabled.
   */
  private def dropsAllTopLevelColumns(
      changes: Array[TableChange],
      tableColumnNames: => Array[String]): Boolean = {
    val deleted = changes.collect {
      case d: TableChange.DeleteColumn if d.fieldNames().length == 1 => d.fieldNames().head
    }.toSet
    deleted.nonEmpty && tableColumnNames.forall(deleted.contains)
  }
}
