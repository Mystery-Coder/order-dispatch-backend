-- Compare every precedence-preserving merge of the two routes.
-- A missing pickup means that order is already on board.
CREATE FUNCTION batch_plan(rider uuid, second_order uuid)
RETURNS TABLE(first_id uuid, second_id uuid, first_m double precision, second_m double precision)
LANGUAGE sql STABLE AS $$
WITH trip AS (
    SELECT l.point AS start, a.id AS aid, b.id AS bid,
           CASE WHEN a.status='READY' THEN ar.pickup END AS ap, a.destination AS ad,
           CASE WHEN b.status='READY' THEN br.pickup END AS bp, b.destination AS bd
    FROM locations l JOIN orders a ON a.rider_id=l.rider_id
    JOIN actors ar ON ar.id=a.restaurant_id
    JOIN orders b ON b.id=second_order JOIN actors br ON br.id=b.restaurant_id
    WHERE l.rider_id=rider AND a.id<>b.id AND a.status IN ('READY','PICKED_UP')
), paths AS (
    SELECT trip.*, options.path FROM trip CROSS JOIN (VALUES
      (ARRAY[1,2,3,4]),(ARRAY[1,3,2,4]),(ARRAY[1,3,4,2]),
      (ARRAY[3,4,1,2]),(ARRAY[3,1,4,2]),(ARRAY[3,1,2,4])
    ) AS options(path)
), distances AS (
    SELECT aid,bid,path,
       cost.am,cost.bm,
       coalesce(ST_Distance(start,ap)+ST_Distance(ap,ad),ST_Distance(start,ad)) AS alone_a,
       coalesce(ST_Distance(start,bp)+ST_Distance(bp,bd),ST_Distance(start,bd)) AS alone_b
    FROM paths CROSS JOIN LATERAL (
        SELECT max(running) FILTER (WHERE stop=2) AS am,
               max(running) FILTER (WHERE stop=4) AS bm
        FROM (
            SELECT stop,sum(ST_Distance(prev,pos)) OVER (ORDER BY seq) AS running
            FROM (
                SELECT stop,seq,pos,lag(pos,1,start) OVER (ORDER BY seq) AS prev
                FROM (
                    SELECT stop,seq,(ARRAY[ap,ad,bp,bd])[stop] AS pos
                    FROM unnest(path) WITH ORDINALITY AS stops(stop,seq)
                ) points WHERE pos IS NOT NULL
            ) legs
        ) cumulative
    ) cost
)
SELECT aid,bid,am,bm FROM distances
WHERE am<=alone_a+least(1500,greatest(300,alone_a*0.30))
  AND bm<=alone_b+least(1500,greatest(300,alone_b*0.30))
ORDER BY greatest(am,bm),am+bm,path LIMIT 1
$$;
