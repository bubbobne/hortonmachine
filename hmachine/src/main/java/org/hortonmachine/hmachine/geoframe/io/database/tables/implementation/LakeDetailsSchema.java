package org.hortonmachine.hmachine.geoframe.io.database.tables.implementation;

import java.util.List;

import org.hortonmachine.hmachine.geoframe.io.database.TableUtils;
import org.hortonmachine.hmachine.geoframe.io.database.tables.GeoFrameGeoTable;
import org.hortonmachine.hmachine.geoframe.io.database.tables.GeoFrameSimpleTable;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.GeoframeGeoTableSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.TableField;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema.ForeignKey;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.BasinPolygonSchema.BasinMultiPolygonField;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.StationDataSchema.StationDataField;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.VariableSchema.VarField;

/**
 * Metadata schema definition for storing lake parameter  database table.
 * 

 *
 * <h2>Table Architecture &amp; Key Design</h2>
 * <ul>
 * <li><b>Table Name:</b> {@code lake_parameter}</li>
 * <li><b>Primary Key:</b> {@link LakeField#ID}</li>
 * <li><b>Foreign Keys:</b> {@link LakeField#ID}</li>
 * </ul>
 *

 * @author Daniele Andreis
 */
public class LakeDetailsSchema extends SimpleAbstractSchema {
	public LakeDetailsSchema() {
		super("lake_parameter", LakeField.class);
	}

	public enum LakeField implements TableField {
		BASIN_ID("id", Long.class), //
		TREND_SLOPE("trend_slope", Double.class);

		private final String columnName;
		private final Class<?> javaType;

		LakeField(String columnName, Class<?> javaType) {
			this.columnName = columnName;
			this.javaType = javaType;
		}

		public String columnName() {
			return columnName;
		}

		public Class<?> javaType() {
			return javaType;
		}

	}

	@Override
	protected List<TableField> primaryKey() {
		// TODO Auto-generated method stub
		return List.of(LakeField.BASIN_ID);
	}

	@Override
	protected List<ForeignKey> foreignKeys() {
		// TODO Auto-generated method stub
		return List
				.of(new ForeignKey(LakeField.BASIN_ID, GeoFrameGeoTable.BASIN.tableName(), BasinMultiPolygonField.ID));

	}

}