import { describe, expect, test } from 'vitest';
import {
  CatalogEntryType,
  DuckDBCatalog,
  DuckDBCatalogEntry,
  DuckDBInstance,
  DuckDBScalarFunction,
  VARCHAR,
} from '../src';
import { withConnection } from './util/testHelpers';

describe('catalog', () => {
  test('look up qualified entries and preserve their actual names and types', async () => {
    await withConnection(async (connection) => {
      try {
        await connection.run("ATTACH ':memory:' AS attached_catalog");
        await connection.run('CREATE SCHEMA attached_catalog.analytics');
        await connection.run('CREATE VIEW attached_catalog.analytics."Sales_🦆" AS SELECT 42 AS i');
        await connection.run('BEGIN TRANSACTION');
        try {
          const catalog = connection.getClientContext().getCatalog('attached_catalog');
          expect(catalog).toBeInstanceOf(DuckDBCatalog);
          expect(catalog!.typeName).toBe('duckdb');
          const entry = catalog!.getEntry(CatalogEntryType.TABLE, 'analytics', 'sales_🦆');
          expect(entry).toBeInstanceOf(DuckDBCatalogEntry);
          expect(entry!.name).toBe('Sales_🦆');
          const type: CatalogEntryType = entry!.type;
          expect(type).toBe(CatalogEntryType.VIEW);
          expect(CatalogEntryType[type]).toBe('VIEW');
        } finally {
          await connection.run('ROLLBACK');
        }
      } finally {
        connection.disconnectSync();
      }
    });
  });

  test('propagate missing results and lookup errors', async () => {
    await withConnection(async (connection) => {
      try {
        const context = connection.clientContext;
        expect(context.getCatalog('memory')).toBeNull();
        await connection.run('BEGIN TRANSACTION');
        try {
          expect(context.getCatalog('missing_catalog')).toBeNull();
          expect(context.getCatalog('')).toBeNull();
          const catalog = context.getCatalog('memory')!;
          expect(catalog.getEntry(CatalogEntryType.TABLE, 'missing_schema', 'missing_entry')).toBeNull();
          expect(catalog.getEntry(CatalogEntryType.TABLE, 'main', 'missing_entry')).toBeNull();
          expect(() => catalog.getEntry(CatalogEntryType.SCHEMA, 'main', 'main'))
            .toThrowError('Catalog entry type SCHEMA is not supported by duckdb catalog lookups');
          expect(() => catalog.getEntry(CatalogEntryType.TABLE, 'main', 'name\0suffix'))
            .toThrowError('Catalog entry names must not contain null bytes');
        } finally {
          await connection.run('ROLLBACK');
        }
      } finally {
        connection.disconnectSync();
      }
    });
  });

  test('look up synchronously in a registered scalar function callback', async () => {
    await withConnection(async (connection) => {
      try {
        await connection.run('CREATE TABLE callback_table(i INTEGER)');
        connection.registerScalarFunction(DuckDBScalarFunction.create({
          name: 'entry_metadata',
          bindFunction: (info) => {
            const catalog = info.clientContext.getCatalog('memory')!;
            const entry = catalog.getEntry(CatalogEntryType.TABLE, 'main', 'callback_table')!;
            info.setBindData(entry);
          },
          mainFunction: (info, input, output) => {
            const entry = info.bindData as DuckDBCatalogEntry;
            for (let row = 0; row < input.rowCount; row++) {
              output.setItem(row, `${entry.name}:${CatalogEntryType[entry.type]}`);
            }
            output.flush();
          },
          returnType: VARCHAR,
        }));
        const result = await connection.runAndReadAll('SELECT entry_metadata()');
        expect(result.getRows()).toEqual([['callback_table:TABLE']]);
      } finally {
        connection.disconnectSync();
      }
    });
  });

  test.each(['COMMIT', 'ROLLBACK', 'disconnect'] as const)(
    'retain catalog and entry metadata after %s', async (boundary) => {
      const instance = await DuckDBInstance.create();
      const connection = await instance.connect();
      try {
        await connection.run('BEGIN TRANSACTION');
        await connection.run('CREATE VIEW "Transient_🦆" AS SELECT 42 AS i');
        const catalog = connection.clientContext.getCatalog('memory')!;
        const entry = catalog.getEntry(
          CatalogEntryType.TABLE, 'main', 'transient_🦆'
        )!;
        expect(entry).toBeInstanceOf(DuckDBCatalogEntry);

        if (boundary === 'disconnect') {
          connection.disconnectSync();
        } else {
          await connection.run(boundary);
        }

        // Read retained metadata for the first time after the boundary.
        // Own data properties cannot invoke native accessors after the boundary.
        expect(Object.getOwnPropertyDescriptor(catalog, 'typeName'))
          .toHaveProperty('value', 'duckdb');
        expect(Object.getOwnPropertyDescriptor(entry, 'name'))
          .toHaveProperty('value', 'Transient_🦆');
        expect(Object.getOwnPropertyDescriptor(entry, 'type'))
          .toHaveProperty('value', CatalogEntryType.VIEW);
        expect(catalog.typeName).toBe('duckdb');
        expect(entry.name).toBe('Transient_🦆');
        expect(entry.type).toBe(CatalogEntryType.VIEW);

        const verification = await instance.connect();
        try {
          await verification.run('BEGIN TRANSACTION');
          try {
            const current = verification.clientContext.getCatalog('memory')!
              .getEntry(CatalogEntryType.TABLE, 'main', 'transient_🦆');
            if (boundary === 'COMMIT') {
              expect(current!.name).toBe('Transient_🦆');
            } else {
              expect(current).toBeNull();
            }
          } finally {
            await verification.run('ROLLBACK');
          }
        } finally {
          verification.disconnectSync();
        }
      } finally {
        connection.disconnectSync();
        instance.closeSync();
      }
    }
  );

  test('throw on lookup after the connection disconnects', async () => {
    const instance = await DuckDBInstance.create();
    try {
      const connection = await instance.connect();
      await connection.run('BEGIN TRANSACTION');
      const catalog = connection.clientContext.getCatalog('memory')!;
      connection.disconnectSync();
      expect(() =>
        catalog.getEntry(CatalogEntryType.TABLE, 'main', 'missing')
      ).toThrow('Connection disconnected');
    } finally {
      instance.closeSync();
    }
  });

  test('retain catalog and entry metadata after detaching the database', async () => {
    const instance = await DuckDBInstance.create();
    const connection = await instance.connect();
    try {
      await connection.run("ATTACH ':memory:' AS attached_catalog");
      await connection.run('CREATE VIEW attached_catalog.example AS SELECT 42');
      await connection.run('BEGIN TRANSACTION');
      const catalog = connection.clientContext.getCatalog('attached_catalog')!;
      const entry = catalog.getEntry(
        CatalogEntryType.TABLE, 'main', 'example'
      )!;
      await connection.run('COMMIT');
      await connection.run('DETACH attached_catalog');

      // Only copied metadata is supported after the catalog's lookup scope ends.
      expect(catalog.typeName).toBe('duckdb');
      expect(entry.name).toBe('example');
      expect(entry.type).toBe(CatalogEntryType.VIEW);

      await connection.run('BEGIN TRANSACTION');
      try {
        expect(connection.clientContext.getCatalog('attached_catalog')).toBeNull();
      } finally {
        await connection.run('ROLLBACK');
      }
    } finally {
      connection.disconnectSync();
      instance.closeSync();
    }
  });

  test('getEntry finds the catalog by name, throwing after DETACH and using a re-attached database', async () => {
    const instance = await DuckDBInstance.create();
    const connection = await instance.connect();
    const second = await instance.connect();
    const notFound =
      'Catalog "other" not found; it may have been detached, or no transaction is active';
    try {
      await connection.run("ATTACH ':memory:' AS other");
      await connection.run('CREATE TABLE other.first(i INTEGER)');
      await connection.run('BEGIN TRANSACTION');
      const catalog = connection.clientContext.getCatalog('other')!;
      expect(catalog.getEntry(CatalogEntryType.TABLE, 'main', 'first')!.name).toBe('first');
      await connection.run('COMMIT');

      expect(() => catalog.getEntry(CatalogEntryType.TABLE, 'main', 'first'))
        .toThrowError(notFound);

      await second.run('DETACH other');
      await connection.run('BEGIN TRANSACTION');
      expect(() => catalog.getEntry(CatalogEntryType.TABLE, 'main', 'first'))
        .toThrowError(notFound);
      await connection.run('ROLLBACK');

      await connection.run("ATTACH ':memory:' AS other");
      await connection.run('CREATE TABLE other.second(i INTEGER)');
      await connection.run('BEGIN TRANSACTION');
      try {
        expect(catalog.getEntry(CatalogEntryType.TABLE, 'main', 'first')).toBeNull();
        expect(catalog.getEntry(CatalogEntryType.TABLE, 'main', 'second')!.name).toBe('second');
      } finally {
        await connection.run('ROLLBACK');
      }
    } finally {
      second.disconnectSync();
      connection.disconnectSync();
      instance.closeSync();
    }
  });
});
