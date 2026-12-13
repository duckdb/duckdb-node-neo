import duckdb from '@duckdb/node-bindings';
import { DuckDBCopyFunctionBindInfo } from './DuckDBCopyFunctionBindInfo';
import { DuckDBCopyFunctionFinalizeInfo } from './DuckDBCopyFunctionFinalizeInfo';
import { DuckDBCopyFunctionGlobalInitInfo } from './DuckDBCopyFunctionGlobalInitInfo';
import { DuckDBCopyFunctionSinkInfo } from './DuckDBCopyFunctionSinkInfo';
import { DuckDBDataChunk } from './DuckDBDataChunk';
import { DuckDBTableFunction } from './DuckDBTableFunction';

export type DuckDBCopyBindFunction = (
  bindInfo: DuckDBCopyFunctionBindInfo,
) => void;

export type DuckDBCopyGlobalInitFunction = (
  globalInitInfo: DuckDBCopyFunctionGlobalInitInfo,
) => void;

/**
 * The chunk belongs to DuckDB and throws once the call returns. Column vectors
 * already taken from it still read their values, which are copies.
 */
export type DuckDBCopySinkFunction = (
  sinkInfo: DuckDBCopyFunctionSinkInfo,
  inputDataChunk: DuckDBDataChunk,
) => void;

export type DuckDBCopyFinalizeFunction = (
  finalizeInfo: DuckDBCopyFunctionFinalizeInfo,
) => void;

/**
 * A file format for `COPY ... TO`, `COPY ... FROM`, or both. Registering
 * copies its name and callbacks into the instance, so it can be destroyed
 * afterwards; the setters throw once it is.
 *
 * For `COPY ... TO`, bind runs once per statement, and global init once per
 * output file (one per partition with `PARTITION_BY`). Sink runs once per
 * chunk, and finalize after the file's last chunk, even with no rows, but
 * not when the COPY fails.
 */
export class DuckDBCopyFunction {
  /** Low-level: the node-bindings `CopyFunction`, read when registered. */
  readonly copy_function: duckdb.CopyFunction;

  public constructor() {
    this.copy_function = duckdb.create_copy_function();
  }

  public static create({
    name,
    bindFunction,
    globalInitFunction,
    sinkFunction,
    finalizeFunction,
    copyFromFunction,
    extraInfo,
  }: {
    name: string;
    bindFunction?: DuckDBCopyBindFunction;
    globalInitFunction?: DuckDBCopyGlobalInitFunction;
    sinkFunction?: DuckDBCopySinkFunction;
    finalizeFunction?: DuckDBCopyFinalizeFunction;
    copyFromFunction?: DuckDBTableFunction;
    extraInfo?: object;
  }): DuckDBCopyFunction {
    const copyFunction = new DuckDBCopyFunction();
    copyFunction.setName(name);
    if (bindFunction !== undefined) {
      copyFunction.setBindFunction(bindFunction);
    }
    if (globalInitFunction !== undefined) {
      copyFunction.setGlobalInitFunction(globalInitFunction);
    }
    if (sinkFunction !== undefined) {
      copyFunction.setSinkFunction(sinkFunction);
    }
    if (finalizeFunction !== undefined) {
      copyFunction.setFinalizeFunction(finalizeFunction);
    }
    if (copyFromFunction !== undefined) {
      copyFunction.setCopyFromFunction(copyFromFunction);
    }
    if (extraInfo !== undefined) {
      copyFunction.setExtraInfo(extraInfo);
    }
    return copyFunction;
  }

  /** Destroying again does nothing. */
  public destroySync() {
    duckdb.destroy_copy_function_sync(this.copy_function);
  }

  /** Same as destroySync; lets `using` destroy the function after it is registered. */
  public [Symbol.dispose]() {
    this.destroySync();
  }

  public setName(name: string) {
    duckdb.copy_function_set_name(this.copy_function, name);
  }

  public setBindFunction(bindFunction: DuckDBCopyBindFunction) {
    duckdb.copy_function_set_bind(this.copy_function, (info) => {
      bindFunction(new DuckDBCopyFunctionBindInfo(info));
    });
  }

  public setGlobalInitFunction(
    globalInitFunction: DuckDBCopyGlobalInitFunction,
  ) {
    duckdb.copy_function_set_global_init(this.copy_function, (info) => {
      globalInitFunction(new DuckDBCopyFunctionGlobalInitInfo(info));
    });
  }

  public setSinkFunction(sinkFunction: DuckDBCopySinkFunction) {
    duckdb.copy_function_set_sink(this.copy_function, (info, input) => {
      sinkFunction(
        new DuckDBCopyFunctionSinkInfo(info),
        new DuckDBDataChunk(input),
      );
    });
  }

  public setFinalizeFunction(finalizeFunction: DuckDBCopyFinalizeFunction) {
    duckdb.copy_function_set_finalize(this.copy_function, (info) => {
      finalizeFunction(new DuckDBCopyFunctionFinalizeInfo(info));
    });
  }

  /**
   * Makes `COPY ... FROM` run the table function, with the file path as its
   * one VARCHAR parameter and the COPY options as named parameters. Its bind
   * reads the target table's columns with `getResultColumnName` and
   * `getResultColumnType` instead of adding result columns.
   *
   * The table function is copied as it is now, so set it up fully first;
   * one without a bind, an init and a main function is ignored.
   */
  public setCopyFromFunction(copyFromFunction: DuckDBTableFunction) {
    duckdb.copy_function_set_copy_from_function(
      this.copy_function,
      copyFromFunction.table_function,
    );
  }

  public setExtraInfo(extraInfo: object) {
    duckdb.copy_function_set_extra_info(this.copy_function, extraInfo);
  }
}
