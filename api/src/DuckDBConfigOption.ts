import duckdb from '@duckdb/node-bindings';
import { createValue } from './createValue';
import { DuckDBType } from './DuckDBType';
import { ConfigOptionScope } from './enums';
import { typeForValue } from './typeForValue';
import { DuckDBValue } from './values';

export interface DuckDBConfigOptionSetting {
  value: DuckDBValue;
  scope: ConfigOptionScope;
}

/**
 * Whichever of `setType` and `setDefaultValue` runs first fixes the option's
 * type: a default set later is cast to it, and a type set later does not
 * change an earlier default. Registering copies the option, so it can be
 * changed and registered again; it keeps its type.
 */
export class DuckDBConfigOption {
  /** Low-level: the node-bindings `ConfigOption`, read when registered. */
  readonly config_option: duckdb.ConfigOption;

  public constructor() {
    this.config_option = duckdb.create_config_option();
  }

  /** Sets the type first, and creates the default value with that type. */
  public static create({
    name,
    type,
    defaultValue,
    defaultScope,
    description,
  }: {
    name: string;
    type?: DuckDBType;
    defaultValue?: DuckDBValue;
    defaultScope?: ConfigOptionScope;
    description?: string;
  }): DuckDBConfigOption {
    const option = new DuckDBConfigOption();
    option.setName(name);
    if (type !== undefined) {
      option.setType(type);
    }
    if (defaultValue !== undefined) {
      option.setDefaultValue(defaultValue, type);
    }
    if (defaultScope !== undefined) {
      option.setDefaultScope(defaultScope);
    }
    if (description !== undefined) {
      option.setDescription(description);
    }
    return option;
  }

  public setName(name: string) {
    duckdb.config_option_set_name(this.config_option, name);
  }

  public setType(type: DuckDBType) {
    duckdb.config_option_set_type(
      this.config_option,
      type.toLogicalType().logical_type,
    );
  }

  /**
   * `type` is the value's type, inferred if omitted. Throws if the option's
   * type is already fixed and the value cannot be cast to it. A null value
   * needs the option's type set first; otherwise the option's type becomes
   * NULL and every `SET` of it fails.
   */
  public setDefaultValue(value: DuckDBValue, type?: DuckDBType) {
    duckdb.config_option_set_default_value(
      this.config_option,
      createValue(type ?? typeForValue(value), value),
    );
  }

  /** The scope a plain `SET` changes; SESSION if not set. */
  public setDefaultScope(defaultScope: ConfigOptionScope) {
    duckdb.config_option_set_default_scope(this.config_option, defaultScope);
  }

  public setDescription(description: string) {
    duckdb.config_option_set_description(this.config_option, description);
  }
}
