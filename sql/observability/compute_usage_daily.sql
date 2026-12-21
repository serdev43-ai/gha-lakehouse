-- Compute used per day and product (DBUs) from the billing system table.
-- Free Edition has a daily quota without a published number (docs/free-edition-limits.md), so this
-- shows the trend and the days compute stopped, not a percentage of the quota.
-- Availability of system.billing.usage on Free Edition: to be verified (free-edition-limits.md).
SELECT usage_date,
       billing_origin_product,
       sku_name,
       round(sum(usage_quantity), 3) AS dbus
FROM system.billing.usage
WHERE usage_date >= date_sub(current_date(), 30)
  AND usage_unit = 'DBU'
GROUP BY usage_date, billing_origin_product, sku_name
ORDER BY usage_date DESC, dbus DESC
