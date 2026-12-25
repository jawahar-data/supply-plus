-- Fails if any component score or final risk_score falls outside [0, 100].
select *
from {{ ref('fact_disruption_risk') }}
where risk_score < 0 or risk_score > 100
   or weather_severity_score < 0 or weather_severity_score > 100
   or shipment_delay_score < 0 or shipment_delay_score > 100
   or inventory_shortage_score < 0 or inventory_shortage_score > 100
   or supplier_disruption_score < 0 or supplier_disruption_score > 100
   or warehouse_congestion_score < 0 or warehouse_congestion_score > 100
