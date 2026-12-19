package catalog_test

import (
	"sort"
	"strings"
	"testing"

	"github.com/omnismith-apps/go-kit/schema"

	"github.com/omnismith-apps/ha-bridge/internal/catalog"
)

func attrsOf(d schema.Desired, template string) []string {
	var out []string
	for _, a := range d.Attributes {
		for _, tpl := range a.Templates {
			if tpl == template {
				out = append(out, a.Slug)
			}
		}
	}
	sort.Strings(out)
	return out
}

func attr(t *testing.T, d schema.Desired, slug string) schema.DesiredAttribute {
	t.Helper()
	for _, a := range d.Attributes {
		if a.Slug == slug {
			return a
		}
	}
	t.Fatalf("attribute %q is not declared", slug)
	return schema.DesiredAttribute{}
}

func TestDesired_HasThreeTemplatesAndTwentyAttributes(t *testing.T) {
	d := catalog.Desired()
	var tpls []string
	for _, tp := range d.Templates {
		tpls = append(tpls, tp.Slug)
	}
	sort.Strings(tpls)
	if got := strings.Join(tpls, ","); got != "ha_device,ha_entity,ha_site" {
		t.Fatalf("templates = %s", got)
	}
	names := map[string]string{"ha_site": "HA site", "ha_device": "HA device", "ha_entity": "HA entity"}
	for _, tp := range d.Templates {
		if tp.Name != names[tp.Slug] {
			t.Errorf("template %s is named %q, want %q", tp.Slug, tp.Name, names[tp.Slug])
		}
	}
	if len(d.Attributes) != 20 {
		t.Fatalf("attributes = %d, want 20", len(d.Attributes))
	}
}

func TestDesired_BindingsPerTemplate(t *testing.T) {
	d := catalog.Desired()
	want := map[string]string{
		"ha_site":   "ha_addon_version,ha_dropped_points,ha_last_error,ha_last_seen_at,ha_name,ha_queue_depth,ha_version",
		"ha_device": "ha_area,ha_manufacturer,ha_model,ha_name,ha_site",
		"ha_entity": "ha_area,ha_available,ha_device,ha_device_class,ha_domain,ha_entity_id,ha_name,ha_site," +
			"ha_state,ha_target_value,ha_unit,ha_value",
	}
	for tpl, slugs := range want {
		if got := strings.Join(attrsOf(d, tpl), ","); got != slugs {
			t.Errorf("%s attributes:\n got %s\nwant %s", tpl, got, slugs)
		}
	}
}

func TestDesired_KindsAreFrozen(t *testing.T) {
	d := catalog.Desired()
	want := map[string]schema.Kind{
		"ha_name": schema.KindText, "ha_version": schema.KindText, "ha_addon_version": schema.KindText,
		"ha_last_error": schema.KindText, "ha_manufacturer": schema.KindText, "ha_model": schema.KindText,
		"ha_area": schema.KindText, "ha_entity_id": schema.KindText, "ha_domain": schema.KindText,
		"ha_device_class": schema.KindText, "ha_unit": schema.KindText, "ha_state": schema.KindText,
		"ha_last_seen_at": schema.KindDatetime, "ha_available": schema.KindBoolean,
		"ha_site": schema.KindReference, "ha_device": schema.KindReference,
		"ha_value": schema.KindMetric, "ha_target_value": schema.KindMetric,
		"ha_queue_depth": schema.KindMetric, "ha_dropped_points": schema.KindMetric,
	}
	for slug, kind := range want {
		if got := attr(t, d, slug).Kind; got != kind {
			t.Errorf("%s is %s, want %s", slug, got, kind)
		}
	}
}

func TestDesired_EveryAttributeHasPrefixAndIsBound(t *testing.T) {
	for _, a := range catalog.Desired().Attributes {
		if !strings.HasPrefix(a.Slug, "ha_") {
			t.Errorf("attribute %q has no ha_ prefix", a.Slug)
		}
		if len(a.Templates) == 0 {
			t.Errorf("attribute %q is bound to no template", a.Slug)
		}
		if a.Component != "ha-bridge" {
			t.Errorf("attribute %q has component %q, want ha-bridge", a.Slug, a.Component)
		}
	}
}

func TestDesired_ReferencesPointToTemplatesWithDisplayName(t *testing.T) {
	d := catalog.Desired()
	templates := map[string]bool{}
	for _, tp := range d.Templates {
		templates[tp.Slug] = true
	}
	for _, slug := range []string{"ha_site", "ha_device"} {
		a := attr(t, d, slug)
		if a.Target != slug {
			t.Errorf("reference %s targets %q, want %q", slug, a.Target, slug)
		}
		if !templates[a.Target] {
			t.Errorf("reference %s targets unknown template %q", slug, a.Target)
		}
		if a.Display != "ha_name" {
			t.Errorf("reference %s shows %q, want ha_name", slug, a.Display)
		}
	}
	// A template never points at itself.
	for _, tpl := range attr(t, d, "ha_site").Templates {
		if tpl == "ha_site" {
			t.Error("the ha_site reference is bound to ha_site")
		}
	}
	for _, tpl := range attr(t, d, "ha_device").Templates {
		if tpl != "ha_entity" {
			t.Errorf("the ha_device reference is bound to %s", tpl)
		}
	}
}

func TestDesired_NameIsTheDisplayAttributeOfAllTemplates(t *testing.T) {
	bound := append([]string(nil), attr(t, catalog.Desired(), "ha_name").Templates...)
	sort.Strings(bound)
	got := strings.Join(bound, ",")
	if got != "ha_device,ha_entity,ha_site" {
		t.Fatalf("ha_name is bound to %s", got)
	}
}
