package store

import (
	"context"
	"time"
)

// Kind 一个埋点种类的自描述：说明它的 dim/val 各列代表什么。
//
// 通用表的代价是列名无语义(dim1..val4)，靠这张表把含义记下来，
// 免得三个月后看着 dim2 猜它是 pool 还是 dex。
type Kind struct {
	Kind    string            `json:"kind"`
	Source  string            `json:"source,omitempty"`
	Dims    map[string]string `json:"dims,omitempty"`
	Vals    map[string]string `json:"vals,omitempty"`
	Note    string            `json:"note,omitempty"`
	Updated int64             `json:"updated,omitempty"`
}

func (d *DB) PutKind(ctx context.Context, k Kind) error {
	dims, _ := jsonMap(k.Dims)
	vals, _ := jsonMap(k.Vals)
	_, err := d.sql.ExecContext(ctx,
		`INSERT INTO kinds(kind,source,dims,vals,note,updated) VALUES(?,?,?,?,?,?)
		 ON CONFLICT(kind) DO UPDATE SET source=excluded.source, dims=excluded.dims,
		   vals=excluded.vals, note=excluded.note, updated=excluded.updated`,
		k.Kind, k.Source, dims, vals, k.Note, time.Now().UnixMilli())
	return err
}

func (d *DB) ListKinds(ctx context.Context) ([]Kind, error) {
	rows, err := d.sql.QueryContext(ctx,
		`SELECT kind,source,dims,vals,note,updated FROM kinds ORDER BY kind`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Kind{}
	for rows.Next() {
		var k Kind
		var dims, vals string
		if err := rows.Scan(&k.Kind, &k.Source, &dims, &vals, &k.Note, &k.Updated); err != nil {
			return nil, err
		}
		k.Dims, _ = parseMap(dims)
		k.Vals, _ = parseMap(vals)
		out = append(out, k)
	}
	return out, rows.Err()
}
