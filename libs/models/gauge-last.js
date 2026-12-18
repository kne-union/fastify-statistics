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
      value: { type: DataTypes.DOUBLE, allowNull: false },
      ts: { type: DataTypes.DATE, allowNull: false }
    },
    options: {
      indexes: [
        {
          name: `idx${options.prefix || ''}${options.modelPrefix || ''}_gauge_last_unique`,
          unique: true,
          fields: ['series_key', 'instance_id']
        }
      ]
    }
  };
};
