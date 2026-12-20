package org.hortonmachine.hmachine.geoframe.io.database.tables.implementation;

import static org.hortonmachine.hmachine.geoframe.io.database.tables.GeoFrameGeoTable.BASIN;

import java.util.List;

import org.hortonmachine.hmachine.geoframe.io.database.tables.GeoFrameSimpleTable;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.TableField;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.ModelComponentSchema.ModelComponentField;

/**
 * Defines the table that stores numeric constants assigned to HRUs for specific
 * component instances in a model.
 *
 * <p>
 * Each row associates one model component instance, one basin (HRU), one
 * constant key and its numeric value. The component instance and basin together
 * identify the context in which the constant is used.
 *
 * <p>
 * The composite primary key prevents duplicate values for the same constant
 * key, component instance and basin.
 *
 * <p>
 * The {@code name_key} should identify a constant declared or otherwise
 * recognized by the corresponding component.
 *
 * @see ModelComponentSchema
 * @see BasinPolygonSchema
 */

public class HRUConstantSchema extends SimpleAbstractSchema {

	public HRUConstantSchema() {
		super("hru_constant", HruConstantField.class);
	}

	public enum HruConstantField implements TableField {
		BASIN_ID("basin_id", Integer.class),
		/*
		 * pay attention here: it's not related to a Component (e.g. dam), but a
		 * componentassociated to a model, in other word, I can use the same component
		 * in different model and assign different variable.
		 */
		MODEL_COMPONENT_ID("model_component_id", Long.class), //
		NAME_KEY("name_key", String.class), //
		VALUE("value", Double.class) //
		;

		private final String columnName;
		private final Class<?> javaType;

		HruConstantField(String columnName, Class<?> javaType) {
			this.columnName = columnName;
			this.javaType = javaType;
		}

		@Override
		public String columnName() {
			return columnName;
		}

		@Override
		public Class<?> javaType() {
			return javaType;
		}
	}

	@Override
	protected List<TableField> primaryKey() {
		return List.of(HruConstantField.MODEL_COMPONENT_ID, HruConstantField.BASIN_ID, HruConstantField.NAME_KEY);
	}

	@Override
	protected List<ForeignKey> foreignKeys() {
		return List.of(
				new ForeignKey(HruConstantField.MODEL_COMPONENT_ID, GeoFrameSimpleTable.MODEL_COMPONENT.name(),
						ModelComponentField.MODEL_COMPONENT_ID),
				new ForeignKey(HruConstantField.BASIN_ID, BASIN.name(),
						BasinPolygonSchema.BasinMultiPolygonField.ID));
	}
}