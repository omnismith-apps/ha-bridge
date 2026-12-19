// Package catalog holds the Omnismith schema that ha-bridge needs.
//
// The slugs in this package are frozen. A later integration for Home
// Assistant writes the same data model, so a slug never changes after data
// exists. Every attribute slug has the prefix ha_. The prefix lets ha-bridge
// share a project with templates that the user made.
package catalog

import "github.com/omnismith-apps/go-kit/schema"

// Template slugs.
const (
	TemplateSite   = "ha_site"
	TemplateDevice = "ha_device"
	TemplateEntity = "ha_entity"
)

// Text attribute slugs.
const (
	// AttrName is the display attribute of all three templates.
	AttrName         = "ha_name"
	AttrVersion      = "ha_version"
	AttrAddonVersion = "ha_addon_version"
	AttrLastError    = "ha_last_error"
	AttrManufacturer = "ha_manufacturer"
	AttrModel        = "ha_model"
	AttrArea         = "ha_area"
	AttrEntityID     = "ha_entity_id"
	AttrDomain       = "ha_domain"
	AttrDeviceClass  = "ha_device_class"
	AttrUnit         = "ha_unit"
	AttrState        = "ha_state"
)

// Attribute slugs of other kinds.
const (
	AttrLastSeenAt = "ha_last_seen_at" // datetime
	AttrAvailable  = "ha_available"    // boolean
	// AttrSiteRef is a reference to a site record.
	AttrSiteRef = "ha_site"
	// AttrDeviceRef is a reference to a device record.
	AttrDeviceRef = "ha_device"
)

// Metric attribute slugs.
const (
	AttrValue         = "ha_value"
	AttrTargetValue   = "ha_target_value"
	AttrQueueDepth    = "ha_queue_depth"
	AttrDroppedPoints = "ha_dropped_points"
)

// component labels the attributes in the plan output and in logs.
const component = "ha-bridge"

// Desired returns the schema that ha-bridge needs in a project.
func Desired() schema.Desired {
	site, device, entity := []string{TemplateSite}, []string{TemplateDevice}, []string{TemplateEntity}
	all := []string{TemplateSite, TemplateDevice, TemplateEntity}
	attr := func(slug, name string, kind schema.Kind, templates []string) schema.DesiredAttribute {
		return schema.DesiredAttribute{Slug: slug, Name: name, Kind: kind, Templates: templates, Component: component}
	}
	ref := func(slug, name, target string, templates []string) schema.DesiredAttribute {
		a := attr(slug, name, schema.KindReference, templates)
		a.Target, a.Display = target, AttrName
		return a
	}
	both := []string{TemplateDevice, TemplateEntity}
	return schema.Desired{
		Templates: []schema.DesiredTemplate{
			{Slug: TemplateSite, Name: "HA site"},
			{Slug: TemplateDevice, Name: "HA device"},
			{Slug: TemplateEntity, Name: "HA entity"},
		},
		Attributes: []schema.DesiredAttribute{
			attr(AttrName, "HA name", schema.KindText, all),

			attr(AttrVersion, "HA version", schema.KindText, site),
			attr(AttrAddonVersion, "HA add-on version", schema.KindText, site),
			attr(AttrLastError, "HA last error", schema.KindText, site),
			attr(AttrLastSeenAt, "HA last seen at", schema.KindDatetime, site),
			attr(AttrQueueDepth, "HA queue depth", schema.KindMetric, site),
			attr(AttrDroppedPoints, "HA dropped points", schema.KindMetric, site),

			attr(AttrManufacturer, "HA manufacturer", schema.KindText, device),
			attr(AttrModel, "HA model", schema.KindText, device),
			attr(AttrArea, "HA area", schema.KindText, both),

			attr(AttrEntityID, "HA entity ID", schema.KindText, entity),
			attr(AttrDomain, "HA domain", schema.KindText, entity),
			attr(AttrDeviceClass, "HA device class", schema.KindText, entity),
			attr(AttrUnit, "HA unit", schema.KindText, entity),
			attr(AttrState, "HA state", schema.KindText, entity),
			attr(AttrAvailable, "HA available", schema.KindBoolean, entity),
			attr(AttrValue, "HA value", schema.KindMetric, entity),
			attr(AttrTargetValue, "HA target value", schema.KindMetric, entity),

			ref(AttrSiteRef, "HA site", TemplateSite, both),
			ref(AttrDeviceRef, "HA device", TemplateDevice, entity),
		},
	}
}
