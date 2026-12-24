package main

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// perfReport — сводка «ytgrab perf [часов]»: по сайтам и движкам — исходы,
// время до первого байта, скорость, смена видеосерверов.
func (s *Stats) perfReport(hours int) error {
	if s.db == nil {
		return fmt.Errorf("база статистики недоступна")
	}
	type row struct {
		site, outcome                                                    string
		kind, engine                                                     *string
		queue, prepare, process, total, speed, mirrors, ok, fail, egress *int64
	}
	since := time.Now().UTC().Add(-time.Duration(hours) * time.Hour).Format(isoMicro)
	rows, err := s.db.Query(`SELECT site, outcome, error_kind, engine, queue_ms, prepare_ms, process_ms,
		total_ms, avg_speed, mirrors, conn_ok, conn_fail, egress_bytes FROM perf WHERE at >= ?`, since)
	if err != nil {
		return err
	}
	defer rows.Close()
	groups := map[string][]row{}
	n := 0
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.site, &r.outcome, &r.kind, &r.engine, &r.queue, &r.prepare, &r.process,
			&r.total, &r.speed, &r.mirrors, &r.ok, &r.fail, &r.egress); err != nil {
			return err
		}
		n++
		if strings.Contains(r.site, "youtube") || strings.Contains(r.site, "youtu.be") {
			r.site = "youtube"
		}
		engine := "-"
		if r.engine != nil {
			engine = *r.engine
		}
		key := r.site + " [" + engine + "]"
		groups[key] = append(groups[key], r)
	}
	fmt.Printf("За %d ч: %d загрузок\n\n", hours, n)
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if a, b := len(groups[keys[i]]), len(groups[keys[j]]); a != b {
			return a > b
		}
		return keys[i] < keys[j]
	})
	pct := func(rs []row, q float64, onlyDone bool, f func(row) *int64, div float64) string {
		var v []int64
		for _, r := range rs {
			if p := f(r); p != nil && (!onlyDone || r.outcome == "finished") {
				v = append(v, *p)
			}
		}
		if len(v) == 0 {
			return "—"
		}
		sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
		return fmt.Sprintf("%.1f", float64(v[min(len(v)-1, int(q*float64(len(v))))])/div)
	}
	val := func(p *int64) int64 {
		if p == nil {
			return 0
		}
		return *p
	}
	for _, k := range keys {
		rs := groups[k]
		out, kinds := map[string]int{}, map[string]int{}
		var switches, via, ok, fail int64
		for _, r := range rs {
			out[r.outcome]++
			if r.kind != nil {
				kinds[*r.kind]++
			}
			if val(r.mirrors) > 1 {
				switches++
			}
			if val(r.egress) > 0 {
				via++
			}
			ok, fail = ok+val(r.ok), fail+val(r.fail)
		}
		fmt.Printf("%s: %d шт — готово %d, ошибок %d, отмен %d\n", k, len(rs),
			out["finished"], out["error"], out["cancelled"])
		if len(kinds) > 0 {
			fmt.Printf("  ошибки: %v\n", kinds)
		}
		prepare := func(r row) *int64 { return r.prepare }
		speed := func(r row) *int64 { return r.speed }
		total := func(r row) *int64 { return r.total }
		process := func(r row) *int64 { return r.process }
		fmt.Printf("  до первого байта: медиана %s с, 90%% %s с\n",
			pct(rs, .5, false, prepare, 1000), pct(rs, .9, false, prepare, 1000))
		fmt.Printf("  скорость: медиана %s МБ/с, худшие 10%% %s МБ/с\n",
			pct(rs, .5, true, speed, 1048576), pct(rs, .1, true, speed, 1048576))
		fmt.Printf("  обработка: медиана %s с, 90%% %s с\n",
			pct(rs, .5, true, process, 1000), pct(rs, .9, true, process, 1000))
		fmt.Printf("  всего на задачу: медиана %s с, 90%% %s с; очередь 90%% %s с\n",
			pct(rs, .5, true, total, 1000), pct(rs, .9, true, total, 1000),
			pct(rs, .9, false, func(r row) *int64 { return r.queue }, 1000))
		if strings.HasSuffix(k, "[racefd]") || strings.HasSuffix(k, "[go]") {
			fmt.Printf("  смена сервера: %d раз, непробившихся соединений %d%%, через egress: %d загрузок\n",
				switches, fail*100/max(1, ok+fail), via)
		}
		fmt.Println()
	}
	return rows.Err()
}
