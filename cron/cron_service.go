package cron

import (
	"fmt"

	cronexpr "github.com/norman-abramovitz/gorhill-cronexpr"
	"github.com/cloudfoundry-community/ocf-scheduler/schedule"

	"github.com/cloudfoundry-community/ocf-scheduler/core"
)

type CronService struct {
	*schedule.Cron
	log     core.LogService
	mapping map[string]schedule.EntryID
}

func NewCronService(log core.LogService) *CronService {
	return &CronService{
		Cron:    schedule.New(),
		log:     log,
		mapping: make(map[string]schedule.EntryID),
	}
}

func (service *CronService) Add(runnable core.Runnable) error {
	schedule := runnable.Schedule()

	process := func() {
		tag := "cron-service"

		if runnable.Job() != nil {
			job := runnable.Job()

			message := fmt.Sprintf(
				"running job %s (%s) [%s]",
				job.Name,
				job.Command,
				schedule.Expression,
			)

			service.log.Info(tag, message)
		} else {
			call := runnable.Call()

			message := fmt.Sprintf(
				"performing call %s (%s) [%s]",
				call.Name,
				call.URL,
				schedule.Expression,
			)

			service.log.Info(tag, message)
		}

		runnable.Run()
	}

	id, err := service.AddFunc(schedule.Expression, process)
	if err != nil {
		return err
	}

	service.mapping[schedule.GUID] = id
	service.logMappingSize("Added job to cron service")

	return nil
}

func (service *CronService) Delete(runnable core.Runnable) error {
	id, found := service.mapping[runnable.Schedule().GUID]
	if !found {
		return fmt.Errorf("no such runner")
	}

	service.Remove(id)
	delete(service.mapping, runnable.Schedule().GUID)
	service.logMappingSize("Deleted job from cron service")

	return nil
}

func (service *CronService) Count() int {
	return len(service.Entries())
}

func (service *CronService) Validate(expression string) error {
	_, err := cronexpr.Parse(expression)

	return err
}

func (service *CronService) MappingSize() int {
	return len(service.mapping)
}

func (service *CronService) logMappingSize(action string) {
	size := service.MappingSize()
	service.log.Info("cron-service", fmt.Sprintf("%s: current mapping size is %d", action, size))
}
