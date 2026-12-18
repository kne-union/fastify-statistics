module.exports = ({ DataTypes, options }) => {
  return {
    model: {
      seriesKey: {
        type: DataTypes.STRING(512),
        allowNull: false,
        field: 'series_key'
      },
      instanceId: {
        type: DataTypes.STRING(128),
        allowNull: false,
        field: 'instance_id'
      },
      level: {
        type: DataTypes.STRING(8),
        allowNull: false
      },
      windowStart: {
        type: DataTypes.DATE,
        allowNull: false,
        field: 'window_start'
      },
      sum: { type: DataTypes.DOUBLE, allowNull: false, defaultValue: 0 },
      count: { type: DataTypes.INTEGER, allowNull: false, defaultValue: 0 },
      min: { type: DataTypes.DOUBLE, allowNull: true },
      max: { type: DataTypes.DOUBLE, allowNull: true },
      bucketsJson: { type: DataTypes.TEXT, allowNull: true, field: 'buckets_json' },
      sketchBlob: { type: DataTypes.TEXT, allowNull: true, field: 'sketch_blob' },
      completeness: {
        type: DataTypes.STRING(32),
        allowNull: false,
        defaultValue: 'complete'
      }
    },
    options: {
      indexes: [
        {
          name: `idx${options.prefix || ''}${options.modelPrefix || ''}_swa_unique`,
          unique: true,
          fields: ['series_key', 'instance_id', 'level', 'window_start']
        },
        {
          name: `idx${options.prefix || ''}${options.modelPrefix || ''}_swa_level_window`,
          fields: ['level', 'window_start']
        }
      ]
    }
  };
};
