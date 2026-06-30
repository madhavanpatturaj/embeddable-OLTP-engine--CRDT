use loro::{LoroDoc, LoroValue};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;
use sqlparser::ast::{Statement, Expr, Assignment, TableFactor, SetExpr};
use sha2::{Sha256, Digest};
use std::collections::BTreeMap;
use std::sync::Arc;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

#[derive(Debug)]
pub struct CoreEngine {
    pub doc: LoroDoc,
}

impl CoreEngine {
    pub fn new() -> Self {
        let doc = LoroDoc::new();
        // Flat architecture guarantees CRDT order-invariance and perfect cell-level LWW
        let _ = doc.get_map("db");
        let _ = doc.get_map("escrow");
        Self { doc }
    }

    pub fn execute_sql(&self, sql: &str) -> Result<String, String> {
        let dialect = GenericDialect {};
        let ast = Parser::parse_sql(&dialect, sql).map_err(|e| format!("{:?}", e))?;

        let db = self.doc.get_map("db");
        let escrow = self.doc.get_map("escrow");

        for statement in ast {
            match statement {
                Statement::Insert { table_name, columns, source, .. } => {
                    let t_name = table_name.to_string().to_lowercase();
                    let col_names: Vec<String> = if !columns.is_empty() {
                        columns.iter().map(|c| c.to_string().to_lowercase()).collect()
                    } else if t_name == "users" {
                        vec!["id".into(), "email".into(), "name".into()]
                    } else {
                        vec!["id".into(), "user_id".into(), "status".into(), "total_cents".into()]
                    };

                    if let Some(s) = source {
                        if let SetExpr::Values(values) = *s.body {
                            for row in values.rows {
                                if row.is_empty() { continue; }
                                let id = row[0].to_string().replace(['\'', '"'], "");

                                db.insert(
                                    &format!("{}:{}:_is_deleted", t_name, id),
                                    LoroValue::String(Arc::new("false".to_string()))
                                ).unwrap();

                                for (i, col_name) in col_names.iter().enumerate() {
                                    if i < row.len() {
                                        let val = row[i].to_string().replace(['\'', '"'], "");
                                        db.insert(
                                            &format!("{}:{}:{}", t_name, id, col_name),
                                            LoroValue::String(Arc::new(val.clone()))
                                        ).unwrap();

                                        if col_name == "email" && !val.is_empty() {
                                            escrow.insert(
                                                &format!("{}:{}", t_name, val),
                                                LoroValue::String(Arc::new(id.clone()))
                                            ).unwrap();
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Statement::Update { table, assignments, selection, .. } => {
                    let t_name = match &table.relation {
                        TableFactor::Table { name, .. } => name.to_string().to_lowercase(),
                        _ => continue,
                    };

                    let id = if let Some(Expr::BinaryOp { right, .. }) = selection {
                        right.to_string().replace(['\'', '"'], "")
                    } else {
                        continue;
                    };

                    // sqlparser v0.43 AST mapping
                    for Assignment { id: col_id, value, .. } in assignments {
                        let col_str = col_id[0].value.to_lowercase();
                        let val_str = value.to_string().replace(['\'', '"'], "");

                        db.insert(
                            &format!("{}:{}:{}", t_name, id, col_str),
                            LoroValue::String(Arc::new(val_str.clone()))
                        ).unwrap();

                        if col_str == "email" && !val_str.is_empty() {
                            escrow.insert(
                                &format!("{}:{}", t_name, val_str),
                                LoroValue::String(Arc::new(id.clone()))
                            ).unwrap();
                        }
                    }
                }
                Statement::Delete { from, selection, .. } => {
                    let t_name = from.first()
                        .and_then(|f| match &f.relation {
                            TableFactor::Table { name, .. } => Some(name.to_string().to_lowercase()),
                            _ => None,
                        })
                        .unwrap_or_default();

                    let id = if let Some(Expr::BinaryOp { right, .. }) = selection {
                        right.to_string().replace(['\'', '"'], "")
                    } else {
                        continue;
                    };

                    db.insert(
                        &format!("{}:{}:_is_deleted", t_name, id),
                        LoroValue::String(Arc::new("true".to_string()))
                    ).unwrap();
                }
                _ => {}
            }
        }
        Ok("OK".to_string())
    }

    fn get_db_map(&self) -> BTreeMap<String, LoroValue> {
        match self.doc.get_map("db").get_value() {
            LoroValue::Map(m) => m.iter().map(|(k, v)| (k.to_string(), v.clone())).collect(),
            _ => BTreeMap::new(),
        }
    }

    fn get_escrow_map(&self) -> BTreeMap<String, String> {
        let mut res = BTreeMap::new();
        if let LoroValue::Map(m) = self.doc.get_map("escrow").get_value() {
            for (k, v) in m.iter() {
                if let LoroValue::String(s) = v {
                    res.insert(k.to_string(), s.to_string());
                }
            }
        }
        res
    }

    pub fn compute_snapshot_state(&self) -> String {
        let db_map = self.get_db_map();
        let escrow_winners = self.get_escrow_map();

        let mut tables: BTreeMap<String, BTreeMap<String, BTreeMap<String, String>>> = BTreeMap::new();

        for (k, v) in &db_map {
            let parts: Vec<&str> = k.split(':').collect();
            if parts.len() != 3 { continue; }

            let t_name = parts[0].to_string();
            let r_id = parts[1].to_string();
            let c_name = parts[2].to_string();

            if let LoroValue::String(s) = v {
                tables.entry(t_name).or_default().entry(r_id).or_default().insert(c_name, s.to_string());
            }
        }

        // Apply Uniqueness Conflict Logic
        for (t_name, rows) in tables.iter_mut() {
            for (r_id, fields) in rows.iter_mut() {
                if let Some(email) = fields.get("email").cloned() {
                    let claim_key = format!("{}:{}", t_name, email);
                    if let Some(winner_id) = escrow_winners.get(&claim_key) {
                        if winner_id != r_id {
                            fields.insert("email".to_string(), format!("{}::conflict::{}", email, r_id));
                        }
                    }
                }
            }
        }

        serde_json::to_string(&tables).unwrap_or_else(|_| "{}".to_string())
    }

    pub fn generate_deterministic_hash(&self) -> String {
        let state = self.compute_snapshot_state();
        let mut hasher = Sha256::new();
        hasher.update(state.as_bytes());
        format!("{:x}", hasher.finalize())
    }
}

// =====================================================================
// 2. PYO3 PYTHON BINDINGS (PyO3 v0.20 compliant)
// =====================================================================
#[pyclass]
pub struct AmLEngine {
    inner: CoreEngine,
}

#[pymethods]
impl AmLEngine {
    #[new]
    pub fn new() -> Self {
        Self { inner: CoreEngine::new() }
    }

    pub fn execute(&self, sql: String) -> PyResult<String> {
        self.inner.execute_sql(&sql)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e))
    }

    pub fn snapshot_hash(&self) -> String {
        self.inner.generate_deterministic_hash()
    }

    pub fn snapshot_state(&self) -> String {
        self.inner.compute_snapshot_state()
    }

    pub fn get_sync_packet<'py>(&self, py: Python<'py>) -> PyResult<&'py PyBytes> {
        let bytes = self.inner.doc.export_snapshot();
        Ok(PyBytes::new(py, &bytes))
    }

    pub fn import_sync_packet(&self, packet: &PyBytes) -> PyResult<String> {
        let bytes = packet.as_bytes();
        self.inner.doc.import(bytes)
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(format!("{:?}", e)))?;
        Ok("SYNC_OK".to_string())
    }
}

#[pymodule]
fn aml_engine(_py: Python, m: &PyModule) -> PyResult<()> {
    m.add_class::<AmLEngine>()?;
    Ok(())
}