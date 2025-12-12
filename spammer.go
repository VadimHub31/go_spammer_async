package main

import (
	"fmt"
	"sort"
	"sync"
)

const (
	limitRequestes = 5
)

type Arch struct {
	mu     sync.Mutex
	emails []User
}

func RunPipeline(cmds ...cmd) <-chan interface{} {
	if len(cmds) == 0 {
		return nil
	}
	wg := new(sync.WaitGroup)

	ch := make([]chan interface{}, len(cmds)+1)
	for i := range ch {
		ch[i] = make(chan interface{})
	}

	wg.Add(1)
	go func() {
		defer func() {
			close(ch[0])
			wg.Done()
		}()
		cmds[0](nil, ch[0])
	}()

	for i := 1; i < len(cmds); i++ {
		wg.Add(1)
		go func(i int) {
			defer func() {
				wg.Done()
				close(ch[i])
			}()
			cmds[i](ch[i-1], ch[i])
		}(i)
	}
	wg.Wait()

	return ch[len(cmds)]
}

func SelectUsers(in, out chan interface{}) {

	wgEmail := &sync.WaitGroup{}
	emailsArch := Arch{mu: sync.Mutex{}, emails: make([]User, 0)}

	for email := range in {
		wgEmail.Add(1)
		go func(email string) {
			defer wgEmail.Done()
			receivedUser := GetUser(email)

			var shouldSend bool
			emailsArch.mu.Lock()
			found := false
			for _, user := range emailsArch.emails {
				if user.Email == receivedUser.Email {
					found = true
					break
				}
			}
			if !found {
				emailsArch.emails = append(emailsArch.emails, receivedUser)
				shouldSend = true
			}
			emailsArch.mu.Unlock()

			if shouldSend {
				out <- receivedUser
			}
		}(email.(string))
	}
	wgEmail.Wait()
	//   in - string
	//   out - User
}

func SelectMessages(in, out chan interface{}) {

	wgMesseges := &sync.WaitGroup{}

	flagSecondUser := false
	previousUser := User{}
	for user := range in {
		if !flagSecondUser {
			previousUser = user.(User)
			flagSecondUser = true
		} else {
			wgMesseges.Add(1)
			go func(currentUser, prevUser User) {
				defer wgMesseges.Done()
				messages, err := GetMessages(currentUser, prevUser)
				if err != nil {
					fmt.Println("Get messeges: ", err)
					return
				}
				for _, message := range messages {
					out <- message
				}
			}(user.(User), previousUser)
			previousUser = User{}
			flagSecondUser = false
		}

	}
	wgMesseges.Add(1)
	go func() {
		defer wgMesseges.Done()
		if previousUser != (User{}) {
			messages, err := GetMessages(previousUser)
			if err != nil {
				fmt.Println("Get messeges: ", err)
				return
			}
			for _, message := range messages {
				out <- message
			}
		}
	}()
	wgMesseges.Wait()

	//   in - User
	//   out - MsgID
}

// Нельзя вызвать больше 5 функций HasSpam() одновременно
func CheckSpam(in, out chan interface{}) {
	limit := make(chan struct{}, limitRequestes)
	wgSpam := &sync.WaitGroup{}

	for msg := range in {
		wgSpam.Add(1)
		go func(id MsgID) {
			defer func() { <-limit }()
			defer wgSpam.Done()
			limit <- struct{}{}
			spam, err := HasSpam(id)
			if err != nil {
				fmt.Println("Check spam: ", err)
				return
			}
			obj := MsgData{id, spam}
			out <- obj
		}(msg.(MsgID))
	}
	wgSpam.Wait()
	close(limit)
	// in - MsgID
	// out - MsgData
}

// Выводит id письма и бул является ли оно спамом
func CombineResults(in, out chan interface{}) {
	data := make([]MsgData, 0)
	for msg := range in {
		data = append(data, msg.(MsgData))
	}
	sort.Slice(data, func(i, j int) bool {
		if data[i].HasSpam != data[j].HasSpam {
			// Сначала идут те, у кого HasSpam == true
			return data[i].HasSpam && !data[j].HasSpam
		}
		// HasSpam одинаков → сортируем по ID
		return data[i].ID < data[j].ID
	})
	for _, msg := range data {
		s := fmt.Sprintf("%v %d", msg.HasSpam, msg.ID)
		out <- s
	}

	// in - MsgData
	// out - string

}
