// nav_tabs.go defines the consolidated sidebar navigation groups and
// horizontal sub-tab bars for grouped console workspaces (Stage 2).
package console

// NavSubTab describes one horizontal sub-tab rendered above a grouped
// workspace page (e.g., Cluster & NATS, Observability, Workers, Config).
type NavSubTab struct {
	Href     string
	Label    string
	Section  string
	CountKey string
	Active   bool
}

const maxSectionNameLen = 64

// navGroupForSection maps any page section name onto the top-level
// sidebar rail item that owns it so the rail stays highlighted across
// sub-tabs without needing 20 separate top-level links.
func navGroupForSection(section string) string {
	if len(section) > maxSectionNameLen {
		panic("navGroupForSection: section name exceeds bound")
	}
	if section == "" {
		return "dashboard"
	}
	switch section {
	case "runs", "agents":
		return "runs"
	case "logs", "traces", "metrics":
		return "observability"
	case "workers", "functions", "task-types":
		return "workers"
	case "server", "services", "connections",
		"streams", "consumers", "concurrency":
		return "cluster"
	case "config", "audit":
		return "config"
	default:
		return section
	}
}

// sectionSubTabs returns the horizontal sub-tab strip for grouped
// workspaces, marking the active section's tab. Standalone routes
// (dashboard, dlq, workflows, triggers, kv) return nil.
func sectionSubTabs(section string) []NavSubTab {
	if len(section) > maxSectionNameLen {
		panic("sectionSubTabs: section name exceeds bound")
	}
	if section == "" {
		return nil
	}
	group := navGroupForSection(section)
	specs := subTabSpecsForGroup(group)
	if len(specs) == 0 {
		return nil
	}
	return markActiveSubTab(specs, section)
}

func subTabSpecsForGroup(group string) []NavSubTab {
	if group == "" {
		panic("subTabSpecsForGroup: empty group")
	}
	if len(group) > maxSectionNameLen {
		panic("subTabSpecsForGroup: group exceeds bound")
	}
	switch group {
	case "runs":
		return []NavSubTab{
			{Href: "/console/runs", Label: "Runs", Section: "runs", CountKey: "runs"},
			{Href: "/console/agents", Label: "Agents", Section: "agents"},
		}
	case "observability":
		return []NavSubTab{
			{Href: "/console/logs", Label: "Logs", Section: "logs"},
			{Href: "/console/traces", Label: "Traces", Section: "traces"},
			{Href: "/console/metrics", Label: "Metrics", Section: "metrics"},
		}
	case "workers":
		return []NavSubTab{
			{Href: "/console/workers", Label: "Workers", Section: "workers", CountKey: "workers"},
			{Href: "/console/functions", Label: "Functions",
				Section: "functions", CountKey: "functions"},
		}
	case "cluster":
		return []NavSubTab{
			{Href: "/console/server", Label: "Server", Section: "server"},
			{Href: "/console/services", Label: "Services",
				Section: "services", CountKey: "services"},
			{Href: "/console/connections", Label: "Connections",
				Section: "connections", CountKey: "connections"},
			{Href: "/console/streams", Label: "Streams",
				Section: "streams", CountKey: "streams"},
			{Href: "/console/consumers", Label: "Consumers",
				Section: "consumers", CountKey: "consumers"},
			{Href: "/console/concurrency", Label: "Concurrency", Section: "concurrency"},
		}
	case "config":
		return []NavSubTab{
			{Href: "/console/config", Label: "Config", Section: "config"},
			{Href: "/console/audit", Label: "Audit", Section: "audit"},
		}
	default:
		return nil
	}
}

func markActiveSubTab(tabs []NavSubTab, section string) []NavSubTab {
	if len(tabs) == 0 {
		panic("markActiveSubTab: empty tabs")
	}
	if section == "" {
		panic("markActiveSubTab: empty section")
	}
	canonical := section
	if canonical == "task-types" {
		canonical = "functions"
	}
	const maxTabs = 16
	for i := 0; i < len(tabs) && i < maxTabs; i++ {
		tabs[i].Active = tabs[i].Section == canonical
	}
	return tabs
}
