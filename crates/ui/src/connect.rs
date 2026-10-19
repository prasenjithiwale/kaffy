//! State of the Kafka Connect screens.

use kaffy_kafka::{ConnectCluster, ConnectTask, Connector};
use ratatui::widgets::TableState;

use crate::groups::Refresh;

#[derive(Debug, Clone, Default)]
pub struct ConnectView {
    pub cluster: Option<ConnectCluster>,
    /// Why the last listing failed (no Connect configured, unreachable, …).
    /// Shown in place of the list, so auto-refresh doesn't flash it every time.
    pub error: Option<String>,
    pub table: TableState,
    pub filter: String,
    pub refresh: Refresh,
}

impl ConnectView {
    /// Connectors whose name, class or state contains the filter.
    pub fn visible(&self) -> Vec<&Connector> {
        let needle = self.filter.to_lowercase();
        self.cluster
            .iter()
            .flat_map(|c| &c.connectors)
            .filter(|c| {
                c.name.to_lowercase().contains(&needle)
                    || c.class()
                        .is_some_and(|k| k.to_lowercase().contains(&needle))
                    || c.state.label().to_lowercase().contains(&needle)
            })
            .collect()
    }

    pub fn selected(&self) -> Option<&Connector> {
        self.visible()
            .get(self.table.selected().unwrap_or(0))
            .copied()
    }

    pub(crate) fn clamp_selection(&mut self) {
        let len = self.visible().len();
        let selected = self.table.selected().unwrap_or(0);
        self.table.select(Some(selected.min(len.saturating_sub(1))));
    }
}

/// One connector: its tasks (selectable) and config (scrolled).
#[derive(Debug, Clone)]
pub struct ConnectorView {
    pub name: String,
    pub connector: Option<Connector>,
    pub table: TableState,
    pub scroll: u16,
    pub refresh: Refresh,
}

impl ConnectorView {
    pub(crate) fn new(name: String) -> Self {
        Self {
            name,
            connector: None,
            table: TableState::default().with_selected(0),
            scroll: 0,
            refresh: Refresh::default(),
        }
    }

    pub fn selected_task(&self) -> Option<&ConnectTask> {
        self.connector
            .as_ref()?
            .tasks
            .get(self.table.selected().unwrap_or(0))
    }
}
