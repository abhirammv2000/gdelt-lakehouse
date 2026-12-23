-- Fails if an event's QuadClass disagrees with the quad class the seed gives its
-- event root. The seed was once wrong for roots 05, 09, 15 and 16, and nothing
-- caught it because the Goldstein averages per class still looked sensible.

select
    c.event_root_code,
    c.quad_class as event_quad_class,
    r.quad_class as seed_quad_class,
    count(*) as event_codes
from {{ ref('dim_cameo_event') }} c
join {{ ref('cameo_event_root') }} r
    on lpad(c.event_root_code, 2, '0') = r.event_root_code
where c.quad_class <> r.quad_class
group by 1, 2, 3
